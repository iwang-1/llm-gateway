"""Dependency failures: Redis and Postgres go away while the provider keeps working."""
import contextlib, os, re
import psycopg, pytest, redis

H = {"Authorization": "Bearer sk-test"}
CHAT = {"model": "claude-a", "messages": [{"role": "user", "content": "hi"}]}
FB = {"claude-a": ["claude-b"]}


class DeadRedis:
    """Stands in for store.r: every command raises ConnectionError."""
    def __getattr__(self, name):
        async def fail(*a, **k): raise redis.ConnectionError("scripted outage")
        return fail

    def pipeline(self, *a, **k): raise redis.ConnectionError("scripted outage")
    async def aclose(self): pass


@contextlib.contextmanager
def redis_down(store):
    real, store.r = store.r, DeadRedis()
    try:
        yield
    finally:
        store.r = real


def metric(text, name, **labels):
    want = "".join(f'{k}="{v}"' for k, v in labels.items())
    for line in text.splitlines():
        m = re.fullmatch(r"(\w+)(?:\{(.*)\})?\s+(\S+)", line)
        if m and m[1] == name and (m[2] or "").replace(",", "") == want:
            return float(m[3])
    return 0.0


@pytest.mark.asyncio
@pytest.mark.parametrize("coalesce", [True, False])
async def test_redis_down_requests_still_served_without_cache_breaker_or_limit(make_env, coalesce):
    async with make_env(cache_ttl=60, breaker_threshold=2, fallbacks=FB, coalesce=coalesce, rpm=1) as (c, store, calls, flaky):
        with redis_down(store):
            for i in range(3):                              # rpm is 1: the limiter is off while Redis is down (fail open)
                r = await c.post("/v1/chat/completions", headers=H, json={**CHAT, "temperature": i})
                assert r.status_code == 200 and r.headers["x-gateway-cache"] == "bypass"
            flaky.script["claude-a"] = ["500"]
            r = await c.post("/v1/chat/completions", headers=H, json={**CHAT, "temperature": 9})
            assert r.status_code == 200 and r.headers["x-gateway-served-by"] == "claude-b"   # failover needs no Redis
            async with c.stream("POST", "/v1/chat/completions", headers=H, json={**CHAT, "stream": True}) as s:
                assert s.status_code == 200 and "[DONE]" in (await s.aread()).decode()
            assert (await c.post("/v1/messages", headers=H, json={**CHAT, "max_tokens": 5})).status_code == 200
            assert len(calls) == 6                          # every request reached the provider exactly once
        (row,) = await store.usage_summary()
        assert row["requests"] == 6                         # and each one was billed once, with Redis down
        text = (await c.get("/metrics")).text
        assert metric(text, "gateway_dependency_errors_total", kind="rate_limit") >= 5
        assert metric(text, "gateway_dependency_errors_total", kind="cache") >= 1


@pytest.mark.asyncio
async def test_redis_down_responses_api_serves_but_history_is_unavailable(make_env):
    async with make_env(rpm=50) as (c, store, _, _):
        with redis_down(store):
            r = await c.post("/v1/responses", headers=H, json={"model": "claude-a", "input": "one"})
            assert r.status_code == 200                     # the answer is returned, only the saved history is lost
            r = await c.post("/v1/responses", headers=H, json={"model": "claude-a", "input": "two", "previous_response_id": "resp_x"})
            assert r.status_code == 503 and "session" in r.json()["detail"]


@pytest.mark.asyncio
async def test_redis_comes_back_and_features_resume(make_env):
    async with make_env(cache_ttl=60, rpm=50) as (c, store, calls, _):
        with redis_down(store):
            assert (await c.post("/v1/chat/completions", headers=H, json=CHAT)).headers["x-gateway-cache"] == "bypass"
        assert (await c.post("/v1/chat/completions", headers=H, json=CHAT)).headers["x-gateway-cache"] == "miss"
        assert (await c.post("/v1/chat/completions", headers=H, json=CHAT)).headers["x-gateway-cache"] == "hit"


@pytest.mark.asyncio
async def test_key_store_down_is_503_not_a_crash_and_healthz_says_so(make_env, monkeypatch):
    async with make_env() as (c, store, calls, _):
        async def down(*a, **k): raise psycopg.OperationalError("scripted outage")
        monkeypatch.setattr(store, "lookup_key", down)
        monkeypatch.setattr(store, "ping_pg", down)
        r = await c.post("/v1/chat/completions", headers=H, json=CHAT)
        assert r.status_code == 503 and calls == []         # nothing can be authorized, nothing reaches the provider
        assert (await c.get("/v1/usage/summary", headers=H)).status_code == 503
        r = await c.get("/healthz")
        assert r.status_code == 503 and r.json()["postgres"] is False


@pytest.mark.asyncio
@pytest.mark.parametrize("stream", [False, True])
async def test_usage_write_failure_does_not_fail_a_paid_response(make_env, monkeypatch, stream):
    async with make_env() as (c, store, calls, _):
        async def down(*a, **k): raise psycopg.OperationalError("scripted outage")
        monkeypatch.setattr(store, "log_usage", down)
        r = await c.post("/v1/chat/completions", headers=H, json={**CHAT, "stream": stream})
        assert r.status_code == 200 and len(calls) == 1
        assert metric((await c.get("/metrics")).text, "gateway_dependency_errors_total", kind="usage_log") == 1


@pytest.mark.asyncio
async def test_healthz_reports_redis_state(make_env):
    async with make_env() as (c, store, _, _):
        assert (await c.get("/healthz")).json() == {"postgres": True, "redis": True}
        with redis_down(store):
            r = await c.get("/healthz")
            assert r.status_code == 200 and r.json() == {"postgres": True, "redis": False}  # degraded, still serving


@pytest.mark.real
@pytest.mark.skipif(os.getenv("REQUIRE_SERVICES") != "1", reason="use scripts/with-services.sh")
@pytest.mark.asyncio
async def test_hung_redis_costs_one_timeout_not_a_stalled_request():
    """A Redis that accepts connections and never answers. The real Store, real Postgres, a silent TCP server."""
    import asyncio, time, httpx
    from conftest import PG, Flaky, mock_upstream
    from llm_bridge.app import create_app
    from llm_bridge.store import Store

    async def silent(reader, writer): await reader.read()           # accept, read, never reply
    server = await asyncio.start_server(silent, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    store = Store(f"redis://127.0.0.1:{port}/0", PG, redis_timeout=0.3)
    flaky = Flaky(mock_upstream([]))
    app = create_app(store, "http://up", "http://up", http=httpx.AsyncClient(transport=flaky.transport), cache_ttl=60)
    try:
        async with app.router.lifespan_context(app):
            await store.create_key("sk-hung", "hung", rpm=5, budget=1)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gw") as c:
                t = time.monotonic()
                r = await c.post("/v1/chat/completions", headers={"Authorization": "Bearer sk-hung"}, json=CHAT)
                assert r.status_code == 200 and time.monotonic() - t < 5   # rate limit and cache each timed out, then it served
    finally:
        server.close()
