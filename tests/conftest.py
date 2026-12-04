import json, pytest, pytest_asyncio, httpx
from fastapi import FastAPI, Request, Header
from fastapi.responses import JSONResponse, StreamingResponse
from llm_bridge.store import Store
from llm_bridge.app import create_app

PG = "postgresql://bridge:bridge@localhost:55432/bridge"
REDIS = "redis://localhost:56379/0"


def mock_upstream(calls):
    """One ASGI app standing in for both Anthropic and OpenAI; records every request."""
    m = FastAPI()

    @m.post("/v1/messages")
    async def anth(req: Request):
        b = await req.json(); calls.append(("anthropic", b))
        if b.get("stream"):
            async def gen():
                for ev in [
                    {"type": "content_block_start", "content_block": {"type": "tool_use", "id": "t1", "name": "get_weather", "input": {}}},
                    {"type": "content_block_delta", "delta": {"type": "input_json_delta", "partial_json": '{"city":'}},
                    {"type": "content_block_delta", "delta": {"type": "input_json_delta", "partial_json": '"SF"}'}},
                    {"type": "message_delta", "delta": {"stop_reason": "tool_use"}}]:
                    yield f"event: {ev['type']}\ndata: {json.dumps(ev)}\n\n"
            return StreamingResponse(gen(), media_type="text/event-stream")
        last = b["messages"][-1]
        if isinstance(last["content"], list) and last["content"][0]["type"] == "tool_result":
            content = [{"type": "text", "text": "It is " + last["content"][0]["content"]}]; stop = "end_turn"
        elif b.get("tools"):
            content = [{"type": "tool_use", "id": "tu_1", "name": b["tools"][0]["name"], "input": {"city": "SF"}}]; stop = "tool_use"
        else:
            content = [{"type": "text", "text": f"echo:{last['content']}|history={len(b['messages'])}"}]; stop = "end_turn"
        return {"id": "msg_1", "model": b["model"], "content": content, "stop_reason": stop,
                "usage": {"input_tokens": 100, "output_tokens": 50}}

    @m.post("/v1/chat/completions")
    async def oai(req: Request):
        b = await req.json(); calls.append(("openai", b))
        return {"id": "c1", "model": b["model"], "choices": [{"index": 0, "finish_reason": "stop",
                "message": {"role": "assistant", "content": "hi from openai"}}],
                "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}}
    return m


@pytest_asyncio.fixture
async def env():
    calls = []
    up = mock_upstream(calls)
    store = Store(REDIS, PG)
    await store.start()
    await store.pg.execute("TRUNCATE usage_log, virtual_keys")
    await store.r.flushdb()
    await store.create_key("sk-test", "ivan", rpm=5, budget=1)
    app = create_app(store, "http://up", "http://up", "ak", "ok", http=httpx.AsyncClient(transport=httpx.ASGITransport(app=up)))
    real = httpx.AsyncClient
    async with app.router.lifespan_context(app):
        async with real(transport=httpx.ASGITransport(app=app), base_url="http://gw") as c:
            yield c, store, calls
