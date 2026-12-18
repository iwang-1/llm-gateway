"""Bad input from clients and broken answers from providers must come back as clear 4xx/5xx, never an unhandled error."""
import pytest

H = {"Authorization": "Bearer sk-test"}
CHAT = {"model": "claude-a", "messages": [{"role": "user", "content": "hi"}]}
BAD = [b"not json", b"", b"[]", b'"text"', b'{"messages":[{"role":"user","content":"x"}]}', b'{"model":7,"messages":[{}]}',
       b'{"model":"gpt-x"}', b'{"model":"gpt-x","messages":"hi"}', b'{"model":"gpt-x","messages":[]}', b'{"model":"gpt-x","messages":["hi"]}']


@pytest.mark.asyncio
@pytest.mark.parametrize("body", BAD)
async def test_malformed_requests_get_400_and_never_reach_the_upstream(make_env, body):
    async with make_env() as (c, store, calls, flaky):
        for path in ("/v1/chat/completions", "/v1/messages"):
            r = await c.post(path, headers={**H, "content-type": "application/json"}, content=body)
            assert r.status_code == 400, (path, r.text)
        r = await c.post("/v1/responses", headers={**H, "content-type": "application/json"}, content=body)
        assert r.status_code == 400
        assert flaky.hits == [] and await store.usage_summary() == []


@pytest.mark.asyncio
async def test_responses_accepts_string_or_item_list_input_only(make_env):
    async with make_env(rpm=50) as (c, _, _, _):
        for ok in ("yo", [{"role": "user", "content": "yo"}]):
            assert (await c.post("/v1/responses", headers=H, json={"model": "claude-a", "input": ok})).status_code == 200
        for bad in ("", [], None, 3):
            assert (await c.post("/v1/responses", headers=H, json={"model": "claude-a", "input": bad})).status_code == 400


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["garbage", "empty"])
async def test_broken_200_from_upstream_is_a_retryable_502(make_env, fault):
    fb = {"claude-a": ["claude-b", "gpt-4o"]}
    async with make_env(fallbacks=fb) as (c, store, _, flaky):
        flaky.script["claude-a"] = [fault]
        r = await c.post("/v1/chat/completions", headers=H, json=CHAT)
        assert r.status_code == 200 and r.headers["x-gateway-served-by"] == "claude-b"
    async with make_env(fallbacks=fb, max_attempts=3) as (c, store, _, flaky):
        flaky.script["gpt-4o"] = [fault]                      # the OpenAI path breaks the same way
        flaky.script["claude-a"] = ["500"]; flaky.script["claude-b"] = ["500"]
        assert (await c.post("/v1/chat/completions", headers=H, json=CHAT)).status_code == 502
        assert await store.usage_summary() == []              # nothing answered, nothing billed


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["garbage", "empty"])
async def test_broken_upstream_answer_on_messages_and_responses(make_env, fault):
    async with make_env() as (c, _, _, flaky):
        flaky.script["claude-a"] = [fault, fault, fault]
        r = await c.post("/v1/messages", headers={"x-api-key": "sk-test"}, json={**CHAT, "max_tokens": 5})
        assert r.status_code == 502
        assert (await c.post("/v1/responses", headers=H, json={"model": "claude-a", "input": "x"})).status_code == 502
