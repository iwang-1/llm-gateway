import asyncio, pytest

H = {"Authorization": "Bearer sk-test"}
CHAT = {"model": "claude-a", "messages": [{"role": "user", "content": "hi"}]}
FB = {"claude-a": ["claude-b", "gpt-4o"]}


async def post(c, body=CHAT, **headers):
    return await c.post("/v1/chat/completions", headers={**H, **headers}, json=body)


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["500", "503", "429", "timeout", "down"])
async def test_fallback_on_retryable_failure(make_env, fault):
    async with make_env(fallbacks=FB) as (c, store, calls, flaky):
        flaky.script["claude-a"] = [fault]
        r = await post(c)
        assert r.status_code == 200
        assert r.headers["x-gateway-served-by"] == "claude-b" and r.headers["x-gateway-attempts"] == "2"
        assert flaky.hits == ["claude-a", "claude-b"]
        (row,) = await store.usage_summary()
        assert row["model"] == "claude-a" and row["fallbacks"] == 1 and row["requests"] == 1


@pytest.mark.asyncio
async def test_fallback_to_other_provider_is_priced_as_served_model(make_env):
    async with make_env(fallbacks={"claude-a": ["gpt-4o"]}) as (c, store, calls, flaky):
        flaky.script["claude-a"] = ["500"]
        r = await post(c)
        assert r.json()["choices"][0]["message"]["content"] == "hi from openai"
        assert calls[-1][0] == "openai"
        (row,) = await store.usage_summary()
        assert row["cost_usd"] == pytest.approx((10 * 2.5 + 5 * 10.0) / 1e6)  # gpt price, 10 in / 5 out tokens


@pytest.mark.asyncio
async def test_retry_budget_bounds_attempts(make_env):
    async with make_env(fallbacks=FB, max_attempts=2) as (c, _, _, flaky):
        flaky.script.update({"claude-a": ["500"], "claude-b": ["503"], "gpt-4o": ["500"]})
        r = await post(c)
        assert r.status_code == 503 and flaky.hits == ["claude-a", "claude-b"]  # gpt-4o never tried: budget is 2
    async with make_env(fallbacks=FB, max_attempts=3) as (c, _, _, flaky):
        flaky.script.update({"claude-a": ["500"], "claude-b": ["503"]})
        assert (await post(c)).headers["x-gateway-served-by"] == "gpt-4o"


@pytest.mark.asyncio
async def test_client_errors_are_not_retried(make_env):
    async with make_env(fallbacks=FB) as (c, _, _, flaky):
        flaky.script["claude-a"] = ["400"]
        assert (await post(c)).status_code == 400 and flaky.hits == ["claude-a"]


@pytest.mark.asyncio
async def test_all_upstreams_failing_returns_error_and_logs_nothing(make_env):
    async with make_env(fallbacks=FB, max_attempts=3) as (c, store, _, flaky):
        flaky.script.update({"claude-a": ["timeout"], "claude-b": ["500"], "gpt-4o": ["429"]})
        assert (await post(c)).status_code == 429
        assert await store.usage_summary() == []


@pytest.mark.asyncio
async def test_no_fallback_configured_behaves_as_before(make_env):
    async with make_env() as (c, _, _, flaky):
        flaky.script["claude-a"] = ["500"]
        assert (await post(c)).status_code == 500 and flaky.hits == ["claude-a"]


@pytest.mark.asyncio
async def test_fallback_on_anthropic_front_door_and_responses(make_env):
    async with make_env(fallbacks=FB) as (c, _, _, flaky):
        flaky.script["claude-a"] = ["500", "500"]
        r = await c.post("/v1/messages", headers={"x-api-key": "sk-test"},
                         json={"model": "claude-a", "max_tokens": 5, "messages": [{"role": "user", "content": "hi"}]})
        assert r.status_code == 200 and r.headers["x-gateway-served-by"] == "claude-b"
        r = await c.post("/v1/responses", headers=H, json={"model": "claude-a", "input": "yo"})
        assert r.status_code == 200 and r.headers["x-gateway-served-by"] == "claude-b"


@pytest.mark.asyncio
async def test_cache_hit_miss_bypass_and_log(make_env):
    async with make_env(cache_ttl=60) as (c, store, calls, flaky):
        r1, r2 = await post(c), await post(c)
        assert (r1.headers["x-gateway-cache"], r2.headers["x-gateway-cache"]) == ("miss", "hit")
        assert r1.json() == r2.json() and len(calls) == 1
        r3 = await post(c, **{"Cache-Control": "no-cache"})
        assert r3.headers["x-gateway-cache"] == "bypass" and len(calls) == 2
        # different params or model are different keys
        await post(c, {**CHAT, "temperature": 0.2})
        await post(c, {**CHAT, "model": "claude-b"})
        assert len(calls) == 4
        rows = {r["model"]: r for r in await store.usage_summary()}
        a = rows["claude-a"]
        assert (a["requests"], a["cache_hits"], a["cache_misses"], a["cache_hit_rate"]) == (4, 1, 2, 1 / 3)
        assert a["prompt_tokens"] == 300  # 3 upstream calls x 100 tokens; the hit adds none


@pytest.mark.asyncio
async def test_cache_is_per_key_and_skips_streams_and_errors(make_env):
    async with make_env(cache_ttl=60, fallbacks=FB) as (c, store, calls, flaky):
        await store.create_key("sk-other", "bob", rpm=50, budget=1)
        await post(c)
        r = await post(c, Authorization="Bearer sk-other")
        assert r.headers["x-gateway-cache"] == "miss"  # another tenant never sees this key's cached answer
        flaky.script["claude-b"] = ["500"]
        assert (await post(c, {**CHAT, "model": "claude-b"})).status_code == 500
        assert (await post(c, {**CHAT, "model": "claude-b"})).headers["x-gateway-cache"] == "miss"  # failure not cached


@pytest.mark.asyncio
async def test_cache_expires(make_env):
    async with make_env(cache_ttl=1) as (c, store, calls, _):
        await post(c)
        await asyncio.sleep(1.2)
        assert (await post(c)).headers["x-gateway-cache"] == "miss"


@pytest.mark.asyncio
async def test_cache_off_by_default(make_env):
    async with make_env() as (c, _, calls, _):
        await post(c); await post(c)
        assert len(calls) == 2


@pytest.mark.asyncio
async def test_usage_summary_values_and_access(make_env):
    async with make_env(admin_key="adm") as (c, store, _, _):
        for ms in (10, 20, 30, 40, 100):
            await store.log_usage("sk-test", "gpt-4o", "openai", 1000, 500, ms)
        await store.create_key("sk-other", "bob", rpm=50, budget=1)
        await store.log_usage("sk-other", "claude-a", "anthropic", 100, 50, 7, served_model="claude-b", cache="miss")
        await store.log_usage("sk-other", "claude-a", "anthropic", 0, 0, 1, served_model="claude-b", cache="hit")
        mine = (await c.get("/v1/usage/summary", headers=H)).json()["rows"]
        assert len(mine) == 1 and mine[0]["owner"] == "ivan"
        assert mine[0]["requests"] == 5 and mine[0]["p50_latency_ms"] == 30 and mine[0]["p95_latency_ms"] == pytest.approx(88)
        assert mine[0]["cost_usd"] == pytest.approx(5 * (1000 * 2.5 + 500 * 10) / 1e6) and mine[0]["cache_hit_rate"] is None
        allrows = (await c.get("/v1/usage/summary", headers={"Authorization": "Bearer adm"})).json()["rows"]
        bob = next(r for r in allrows if r["owner"] == "bob")
        assert len(allrows) == 2 and bob["fallbacks"] == 1  # the cache hit is not a fallback and bob["cache_hit_rate"] == 0.5
        assert (await c.get("/v1/usage/summary")).status_code == 401
        assert (await c.get("/v1/usage/summary", headers={"Authorization": "Bearer nope"})).status_code == 401
        assert (await c.post("/v1/usage/summary", headers=H)).status_code == 405


@pytest.mark.asyncio
async def test_usage_summary_date_filter_and_latency_histogram(make_env):
    from datetime import datetime, timezone
    d = lambda day: datetime(2026, 1, day, 12, tzinfo=timezone.utc)
    async with make_env() as (c, store, _, _):
        for day, ms in ((1, 5), (2, 10), (2, 11), (3, 300), (4, 5000)):
            await store.log_usage("sk-test", "gpt-4o", "openai", 10, 5, ms, ts=d(day))
        rows = lambda **q: c.get("/v1/usage/summary", headers=H, params=q)
        (r,) = (await rows()).json()["rows"]
        assert r["requests"] == 5
        assert list(r["latency_histogram_ms"].items()) == [("<=10", 2), ("<=25", 1), ("<=50", 0), ("<=100", 0),
                                                           ("<=250", 0), ("<=500", 1), ("<=1000", 0), ("<=2500", 0), (">2500", 1)]
        (r,) = (await rows(since="2026-01-02", until="2026-01-04")).json()["rows"]   # since inclusive, until exclusive
        assert r["requests"] == 3 and sum(r["latency_histogram_ms"].values()) == 3
        (r,) = (await rows(since="2026-01-03T12:00:00Z")).json()["rows"]
        assert r["requests"] == 2 and r["cost_usd"] == pytest.approx(2 * (10 * 2.5 + 5 * 10) / 1e6)
        assert (await rows(until="2026-01-01")).json()["rows"] == []
        assert (await rows(since="yesterday")).status_code == 400
        assert (await rows(since="2026-01-02T00:00:00+00:00", until="2026-01-03")).json()["rows"][0]["requests"] == 2
