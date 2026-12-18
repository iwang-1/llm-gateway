"""/metrics: Prometheus text exposition of what the gateway did."""
import pytest
from test_outages import metric

H = {"Authorization": "Bearer sk-test"}
CHAT = {"model": "claude-a", "messages": [{"role": "user", "content": "hi"}]}


@pytest.mark.asyncio
async def test_counts_requests_cache_fallbacks_and_upstream_attempts(make_env):
    async with make_env(cache_ttl=60, fallbacks={"claude-a": ["claude-b"]}, rpm=50) as (c, _, _, flaky):
        flaky.script["claude-a"] = ["503"]
        await c.post("/v1/chat/completions", headers=H, json=CHAT)          # miss, served by the fallback
        await c.post("/v1/chat/completions", headers=H, json=CHAT)          # hit
        await c.post("/v1/chat/completions", headers={"Authorization": "Bearer nope"}, json=CHAT)   # 401
        t = (await c.get("/metrics")).text
        ep = "/v1/chat/completions"
        assert metric(t, "gateway_requests_total", endpoint=ep, status="200") == 2
        assert metric(t, "gateway_requests_total", endpoint=ep, status="401") == 1
        assert metric(t, "gateway_cache_responses_total", outcome="miss") == 1
        assert metric(t, "gateway_cache_responses_total", outcome="hit") == 1
        assert metric(t, "gateway_fallback_responses_total") == 1
        assert metric(t, "gateway_upstream_attempts_total", model="claude-a", result="error") == 1
        assert metric(t, "gateway_upstream_attempts_total", model="claude-b", result="ok") == 1
        assert metric(t, "gateway_request_duration_seconds_count", endpoint=ep) == 3
        assert metric(t, "gateway_request_duration_seconds_bucket", endpoint=ep, le="+Inf") == 3
        assert metric(t, "gateway_request_duration_seconds_bucket", endpoint=ep, le="10") == 3


@pytest.mark.asyncio
async def test_breaker_state_is_exposed_as_a_gauge(make_env):
    async with make_env(fallbacks={"claude-a": ["claude-b"]}, breaker_threshold=2) as (c, _, _, flaky):
        t = (await c.get("/metrics")).text
        assert metric(t, "gateway_breaker_open", model="claude-a") == 0 and "gateway_breaker_open" in t
        flaky.script["claude-a"] = ["500", "500"]
        for i in range(2):
            await c.post("/v1/chat/completions", headers=H, json={**CHAT, "temperature": i})
        t = (await c.get("/metrics")).text
        assert metric(t, "gateway_breaker_open", model="claude-a") == 1 and metric(t, "gateway_breaker_open", model="claude-b") == 0


@pytest.mark.asyncio
async def test_metrics_need_the_admin_key_when_one_is_set(make_env):
    async with make_env(admin_key="adm") as (c, _, _, _):
        assert (await c.get("/metrics")).status_code == 401
        assert (await c.get("/metrics", headers={"Authorization": "Bearer sk-test"})).status_code == 401
        assert (await c.get("/metrics", headers={"Authorization": "Bearer adm"})).status_code == 200
