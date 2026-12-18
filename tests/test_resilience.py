"""Streaming failover, backoff with Retry-After, and the per-model circuit breaker."""
import asyncio, json, random, pytest

H = {"Authorization": "Bearer sk-test"}
FB = {"claude-a": ["claude-b", "gpt-4o"]}


async def stream(c, model="claude-a", **headers):
    """Returns (status, response headers, list of SSE data payloads)."""
    async with c.stream("POST", "/v1/chat/completions", headers={**H, **headers}, json={
            "model": model, "stream": True, "messages": [{"role": "user", "content": "hi"}]}) as r:
        return r.status_code, r.headers, [l[6:] async for l in r.aiter_lines() if l.startswith("data: ")]


def text(payloads):
    return "".join(json.loads(p)["choices"][0]["delta"].get("content", "") for p in payloads
                   if p != "[DONE]" and "choices" in json.loads(p) and json.loads(p)["choices"])


def sleeper():
    out = []
    async def sleep(d): out.append(d)
    return out, sleep


# ---- streaming

@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["500", "503", "429", "timeout", "down"])
async def test_stream_falls_back_before_first_byte(make_env, fault):
    async with make_env(fallbacks=FB) as (c, store, calls, flaky):
        flaky.script["claude-a"] = [fault]
        status, h, data = await stream(c)
        assert status == 200 and h["x-gateway-served-by"] == "claude-b" and h["x-gateway-attempts"] == "2"
        assert flaky.hits == ["claude-a", "claude-b"] and data[-1] == "[DONE]"
        (row,) = await store.usage_summary()
        assert row["fallbacks"] == 1 and row["requests"] == 1


@pytest.mark.asyncio
async def test_stream_fallback_to_openai_provider_and_usage_logged(make_env):
    async with make_env(fallbacks={"claude-a": ["gpt-4o"]}) as (c, store, calls, flaky):
        flaky.script["claude-a"] = ["500"]
        status, h, data = await stream(c)
        assert text(data) == "hello world" and h["x-gateway-served-by"] == "gpt-4o"
        assert all("usage" not in json.loads(p) for p in data if p != "[DONE]")  # client did not ask for the usage chunk
        (row,) = await store.usage_summary()
        assert (row["prompt_tokens"], row["completion_tokens"]) == (10, 5)
        assert row["cost_usd"] == pytest.approx((10 * 2.5 + 5 * 10.0) / 1e6)


@pytest.mark.asyncio
async def test_stream_error_after_first_chunk_is_surfaced_not_retried(make_env):
    async with make_env(fallbacks=FB) as (c, store, calls, flaky):
        flaky.script["claude-a"] = ["cut"]
        status, h, data = await stream(c)
        assert status == 200 and h["x-gateway-served-by"] == "claude-a"
        assert text(data[:-1]) == "hel" and "[DONE]" not in data  # one good chunk, then an error event, no clean end
        err = json.loads(data[-1])["error"]
        assert err["type"] == "upstream_error" and "ReadError" in err["message"]
        assert flaky.hits == ["claude-a"]       # no switch of provider mid-stream
        assert await store.usage_summary() == []  # an incomplete stream is not logged as a finished call


@pytest.mark.asyncio
async def test_stream_client_error_not_retried_and_all_failing_returns_error(make_env):
    async with make_env(fallbacks=FB) as (c, _, _, flaky):
        flaky.script["claude-a"] = ["400"]
        assert (await stream(c))[0] == 400 and flaky.hits == ["claude-a"]
    async with make_env(fallbacks=FB) as (c, store, _, flaky):
        flaky.script.update({"claude-a": ["500"], "claude-b": ["503"]})
        assert (await stream(c))[0] == 503 and await store.usage_summary() == []


@pytest.mark.asyncio
async def test_streamed_response_cached_for_exact_repeat(make_env):
    async with make_env(cache_ttl=60) as (c, store, calls, _):
        s1, h1, d1 = await stream(c)
        s2, h2, d2 = await stream(c)
        assert (h1["x-gateway-cache"], h2["x-gateway-cache"]) == ("miss", "hit")
        assert d1 == d2 and len(calls) == 1
        assert (await stream(c, **{"Cache-Control": "no-cache"}))[1]["x-gateway-cache"] == "bypass" and len(calls) == 2
        (row,) = await store.usage_summary()
        assert row["cache_hits"] == 1 and row["cache_misses"] == 1


@pytest.mark.asyncio
async def test_cut_stream_is_not_cached(make_env):
    async with make_env(cache_ttl=60) as (c, _, calls, flaky):
        flaky.script["claude-a"] = ["cut"]
        await stream(c)
        assert (await stream(c))[1]["x-gateway-cache"] == "miss" and len(calls) == 1  # second call reached the upstream


@pytest.mark.asyncio
async def test_stream_on_other_endpoints_is_rejected(env):
    c, _, calls = env
    r = await c.post("/v1/messages", headers={"x-api-key": "sk-test"}, json={"model": "claude-a", "stream": True, "max_tokens": 5,
                     "messages": [{"role": "user", "content": "hi"}]})
    assert r.status_code == 400
    assert (await c.post("/v1/responses", headers=H, json={"model": "claude-a", "stream": True, "input": "x"})).status_code == 400
    assert calls == []


# ---- backoff

@pytest.mark.asyncio
async def test_backoff_is_full_jitter_within_exponential_cap(make_env):
    slept, sleep = sleeper()
    async with make_env(fallbacks=FB, max_attempts=3, backoff_base=1.0, backoff_max=10, sleep=sleep, rng=random.Random(3)) as (c, _, _, flaky):
        flaky.script.update({"claude-a": ["500"], "claude-b": ["503"]})
        r = await c.post("/v1/chat/completions", headers=H, json={"model": "claude-a", "messages": [{"role": "user", "content": "hi"}]})
        assert r.status_code == 200 and len(slept) == 2
        assert 0 <= slept[0] <= 1.0 and 0 <= slept[1] <= 2.0  # base * 2^(n-1)
        assert slept[0] != slept[1]


@pytest.mark.asyncio
async def test_no_sleep_after_last_attempt_or_on_success_or_client_error(make_env):
    slept, sleep = sleeper()
    body = {"model": "claude-a", "messages": [{"role": "user", "content": "hi"}]}
    async with make_env(fallbacks=FB, max_attempts=2, sleep=sleep) as (c, _, _, flaky):
        flaky.script.update({"claude-a": ["500"], "claude-b": ["500"]})
        assert (await c.post("/v1/chat/completions", headers=H, json=body)).status_code == 500
        assert len(slept) == 1                       # between the two tries only
        assert (await c.post("/v1/chat/completions", headers=H, json=body)).status_code == 200 and len(slept) == 1
        flaky.script["claude-a"] = ["400"]
        await c.post("/v1/chat/completions", headers=H, json={**body, "temperature": 1})
        assert len(slept) == 1


@pytest.mark.asyncio
async def test_retry_after_is_honoured_and_capped(make_env):
    slept, sleep = sleeper()
    body = {"model": "claude-a", "messages": [{"role": "user", "content": "hi"}]}
    async with make_env(fallbacks=FB, backoff_base=0.01, backoff_max=5, sleep=sleep) as (c, _, _, flaky):
        flaky.script["claude-a"] = ["429:3"]
        assert (await c.post("/v1/chat/completions", headers=H, json=body)).status_code == 200
        assert slept == [3.0]                        # longer than the jitter ceiling (0.01), so Retry-After wins
        flaky.script["claude-a"] = ["503:120"]
        await c.post("/v1/chat/completions", headers=H, json={**body, "temperature": 1})
        assert slept[-1] == 5                        # a 2 minute Retry-After cannot stall a request past backoff_max
        flaky.script["claude-a"] = ["429:soon"]
        await c.post("/v1/chat/completions", headers=H, json={**body, "temperature": 2})
        assert slept[-1] <= 0.01                     # an unparseable header is ignored


@pytest.mark.asyncio
async def test_retry_after_on_stream_failover(make_env):
    slept, sleep = sleeper()
    async with make_env(fallbacks=FB, backoff_base=0.01, sleep=sleep) as (c, _, _, flaky):
        flaky.script["claude-a"] = ["429:1"]
        assert (await stream(c))[0] == 200 and slept == [1.0]


# ---- circuit breaker

CHAT = {"model": "claude-a", "messages": [{"role": "user", "content": "hi"}]}


async def chat(c, **extra):
    return await c.post("/v1/chat/completions", headers=H, json={**CHAT, **extra})


@pytest.mark.asyncio
async def test_breaker_opens_after_threshold_and_skips_model(make_env):
    async with make_env(fallbacks=FB, breaker_threshold=2, sleep=sleeper()[1]) as (c, _, _, flaky):
        flaky.script["claude-a"] = ["500", "500"]
        for i in range(2):
            assert (await chat(c, temperature=i)).headers["x-gateway-served-by"] == "claude-b"
        assert flaky.hits == ["claude-a", "claude-b", "claude-a", "claude-b"]
        r = await chat(c, temperature=9)             # breaker is open: claude-a is not even tried
        assert flaky.hits[4:] == ["claude-b"] and r.headers["x-gateway-attempts"] == "1" and r.status_code == 200


@pytest.mark.asyncio
async def test_breaker_counts_only_retryable_failures_and_resets_on_success(make_env):
    async with make_env(fallbacks=FB, breaker_threshold=2, sleep=sleeper()[1]) as (c, _, _, flaky):
        flaky.script["claude-a"] = ["400"]           # client error: not the provider's fault
        await chat(c)
        flaky.script["claude-a"] = ["500", "ok", "500"]
        for i in range(3):
            await chat(c, temperature=i)             # fail, succeed (clears the count), fail: never 2 in a row
        assert flaky.hits.count("claude-a") == 4
        await chat(c, temperature=7)
        assert flaky.hits.count("claude-a") == 5     # still closed


@pytest.mark.asyncio
async def test_breaker_failures_outside_window_do_not_accumulate(make_env):
    async with make_env(fallbacks=FB, breaker_threshold=2, breaker_window=1, sleep=sleeper()[1]) as (c, _, _, flaky):
        flaky.script["claude-a"] = ["500", "500"]
        await chat(c, temperature=1)
        await asyncio.sleep(1.2)
        await chat(c, temperature=2)
        await chat(c, temperature=3)
        assert flaky.hits.count("claude-a") == 3     # the two failures were 1.2 s apart: breaker stayed closed


@pytest.mark.asyncio
async def test_breaker_half_open_after_cooldown(make_env):
    async with make_env(fallbacks=FB, breaker_threshold=2, breaker_cooldown=1, sleep=sleeper()[1]) as (c, _, _, flaky):
        flaky.script["claude-a"] = ["500", "500", "500"]
        await chat(c, temperature=1); await chat(c, temperature=2)   # opens
        await asyncio.sleep(1.2)                                     # cooldown over: one probe goes to claude-a
        await chat(c, temperature=3)                                 # probe fails: one failure re-opens it
        n = flaky.hits.count("claude-a")
        await chat(c, temperature=4)
        assert n == 3 and flaky.hits.count("claude-a") == 3          # skipped again
        await asyncio.sleep(1.2)
        r = await chat(c, temperature=5)                             # probe succeeds
        assert r.headers["x-gateway-served-by"] == "claude-a"


@pytest.mark.asyncio
async def test_breaker_all_open_still_tries_primary_and_applies_to_streams(make_env):
    async with make_env(fallbacks={"claude-a": ["claude-b"]}, breaker_threshold=1, breaker_cooldown=30, sleep=sleeper()[1]) as (c, _, _, flaky):
        flaky.script.update({"claude-a": ["500"], "claude-b": ["500"]})
        assert (await chat(c)).status_code == 500    # both now open
        r = await chat(c, temperature=1)             # nothing to skip to: the primary is tried so the system can recover
        assert r.status_code == 200 and flaky.hits == ["claude-a", "claude-b", "claude-a"]
    async with make_env(fallbacks=FB, breaker_threshold=1, sleep=sleeper()[1]) as (c, _, _, flaky):
        flaky.script["claude-a"] = ["500"]
        await chat(c)
        status, h, _ = await stream(c)
        assert h["x-gateway-served-by"] == "claude-b" and h["x-gateway-attempts"] == "1"


@pytest.mark.asyncio
async def test_no_openai_key_sends_no_authorization_header():
    import httpx
    from llm_bridge.app import create_app
    from memstore import MemoryStore
    seen = []

    async def handle(req):
        seen.append(req.headers.get("authorization"))
        return httpx.Response(200, json={"choices": [{"message": {"content": "x"}}], "usage": {}})
    store = MemoryStore(); await store.create_key("k", "o")
    app = create_app(store, "http://up", "http://up", openai_key="", http=httpx.AsyncClient(transport=httpx.MockTransport(handle)))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gw") as c:
        assert (await c.post("/v1/chat/completions", headers={"Authorization": "Bearer k"},
                             json={"model": "gpt-x", "messages": [{"role": "user", "content": "x"}]})).status_code == 200
    assert seen == [None]
