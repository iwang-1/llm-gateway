import asyncio, contextlib, json, os, pytest, pytest_asyncio, httpx
from fastapi import FastAPI, Request, Header
from fastapi.responses import JSONResponse, StreamingResponse
from llm_bridge.store import Store
from llm_bridge.app import create_app
from memstore import MemoryStore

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
        if b.get("stream"):
            async def gen():
                for d in ({"content": "hello"}, {"content": " world"}):
                    yield "data: " + json.dumps({"object": "chat.completion.chunk", "choices": [{"index": 0, "delta": d, "finish_reason": None}]}) + "\n\n"
                yield "data: " + json.dumps({"object": "chat.completion.chunk", "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]}) + "\n\n"
                yield "data: " + json.dumps({"choices": [], "usage": {"prompt_tokens": 10, "completion_tokens": 5}}) + "\n\n"
                yield "data: [DONE]\n\n"
            return StreamingResponse(gen(), media_type="text/event-stream")
        return {"id": "c1", "model": b["model"], "choices": [{"index": 0, "finish_reason": "stop",
                "message": {"role": "assistant", "content": "hi from openai"}}],
                "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}}
    return m


class Cut(httpx.AsyncByteStream):
    def __init__(self, model): self.model = model

    async def __aiter__(self):
        if self.model.startswith("claude"):
            yield b'event: content_block_delta\ndata: {"type":"content_block_delta","delta":{"type":"text_delta","text":"hel"}}\n\n'
        else:
            yield b'data: {"choices":[{"index":0,"delta":{"content":"hel"},"finish_reason":null}]}\n\n'
        raise httpx.ReadError("scripted cut")


class Flaky:
    """Transport that wraps the mock upstream and misbehaves on a script: script[model] = ['500', 'timeout', ...],
    consumed one entry per request for that model; once empty (or 'ok') the request reaches the real mock."""

    def __init__(self, upstream_app, delay=0.0):
        self.ok = httpx.ASGITransport(app=upstream_app)
        self.script, self.hits, self.delay = {}, [], delay
        self.transport = httpx.MockTransport(self.handle)

    async def handle(self, request: httpx.Request):
        model = json.loads(request.content)["model"]
        self.hits.append(model)
        step = (self.script.get(model) or ["ok"]).pop(0) if self.script.get(model) else "ok"
        if step == "timeout":
            raise httpx.ReadTimeout("scripted", request=request)
        if step == "down":
            raise httpx.ConnectError("scripted", request=request)
        if step == "cut":  # 200 and one good chunk, then the connection dies
            return httpx.Response(200, stream=Cut(model))
        if step != "ok":  # "429:2" = status 429 with Retry-After: 2
            status, _, ra = step.partition(":")
            return httpx.Response(int(status), json={"error": f"scripted {step}"}, headers={"retry-after": ra} if ra else {})
        if self.delay:
            await asyncio.sleep(self.delay)
        return await self.ok.handle_async_request(request)


@contextlib.asynccontextmanager
async def build_env(backend, **app_kw):
    """Yields (client, store, calls, flaky). backend 'memory' = fakeredis + in-memory usage log (always runnable);
    'real' = the Redis + Postgres from docker-compose (CI)."""
    calls = []
    flaky = Flaky(mock_upstream(calls), delay=app_kw.pop("upstream_delay", 0.0))
    if backend == "memory":
        store = MemoryStore()
    else:
        store = Store(REDIS, PG)
    await store.start()
    if backend == "real":
        await store.pg.execute("TRUNCATE usage_log, virtual_keys")
        await store.r.flushdb()
    await store.create_key("sk-test", "ivan", rpm=app_kw.pop("rpm", 5), budget=1)
    app = create_app(store, "http://up", "http://up", "ak", "ok", http=httpx.AsyncClient(transport=flaky.transport), **app_kw)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gw") as c:
            yield c, store, calls, flaky


def _backends():
    return ["memory", "real"] if os.environ.get("REQUIRE_SERVICES") else ["memory", pytest.param("real", marks=pytest.mark.real)]


@pytest_asyncio.fixture(params=_backends())
async def env(request):
    async with _guard(request.param, build_env(request.param)) as (c, store, calls, _):
        yield c, store, calls


@pytest_asyncio.fixture(params=_backends())
async def make_env(request):
    """Factory for tests that need custom gateway settings: `async with make_env(fallbacks=...) as (c, store, calls, flaky)`."""
    return lambda **kw: _guard(request.param, build_env(request.param, **kw))


@contextlib.asynccontextmanager
async def _guard(backend, cm):
    """Without REQUIRE_SERVICES, skip the real-service variant when Redis/Postgres are not reachable. In CI it must fail."""
    try:
        ctx = await cm.__aenter__()
    except Exception as e:
        if backend == "real" and not os.environ.get("REQUIRE_SERVICES"):
            pytest.skip(f"redis/postgres not reachable: {type(e).__name__}")
        raise
    try:
        yield ctx
    finally:
        await cm.__aexit__(None, None, None)
