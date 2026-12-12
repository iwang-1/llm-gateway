import json

import pytest

from test_resilience import stream


GOOD = {
    "gpt-x": b'data: {"choices":[{"delta":{"content":"first"}}]}\n\n',
    "claude-x": b'data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"first"}}\n\n',
}


@pytest.mark.parametrize("model", GOOD)
@pytest.mark.parametrize("suffix", [b"", b"data: {\n\n", b'data: {"type":"error","error":{"message":"partial"}}\n\n'])
async def test_early_eof_or_bad_event_after_output_never_retries_or_caches(make_env, model, suffix):
    async with make_env(cache_ttl=60, fallbacks={model: ["gpt-b"]}) as (c, store, _, flaky):
        flaky.script[model] = [GOOD[model] + suffix]
        status, _, data = await stream(c, model)
        assert status == 200 and len(data) == 2
        assert json.loads(data[0])["choices"][0]["delta"]["content"] == "first"
        assert json.loads(data[1])["error"]["type"] == "upstream_error"
        assert flaky.hits == [model] and not await store.usage_summary()
        assert (await stream(c, model))[1]["x-gateway-cache"] == "miss"
        assert flaky.hits == [model, model]


@pytest.mark.parametrize("bad", [b"", b"data: [DONE]\n\n", b"data: bad-json\n\n", b'data: {"error":{}}\n\n'])
async def test_no_first_chunk_can_still_switch_provider(make_env, bad):
    async with make_env(fallbacks={"gpt-a": ["gpt-b"]}) as (c, store, _, flaky):
        flaky.script["gpt-a"] = [bad]
        status, headers, data = await stream(c, "gpt-a")
        assert status == 200 and data[-1] == "[DONE]"
        assert headers["x-gateway-served-by"] == "gpt-b"
        assert flaky.hits == ["gpt-a", "gpt-b"]
        row, = await store.usage_summary()
        assert row["fallbacks"] == 1


async def test_multiline_event_and_end_marker_without_space(make_env):
    async with make_env(cache_ttl=60) as (c, _, _, flaky):
        flaky.script["gpt-a"] = [
            b': ping\r\n\r\ndata:{"choices":\r\ndata: [{"delta":{"content":"ok"}}]}\r\n\r\n'
            b'data:[DONE]\r\n\r\ndata: invalid after end\n\n'
        ]
        status, _, data = await stream(c, "gpt-a")
        assert status == 200 and len(data) == 2 and data[-1] == "[DONE]"
        assert json.loads(data[0])["choices"][0]["delta"]["content"] == "ok"
        assert (await stream(c, "gpt-a"))[1]["x-gateway-cache"] == "hit"
