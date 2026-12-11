"""Reproducible measurements against a fake upstream (no network, no Redis/Postgres, no spend).
Run: python scripts/bench.py   (needs fakeredis; uses the in-memory store from tests/)
The upstream is simulated: it sleeps UPSTREAM_MS per call and fails on a fixed seeded schedule, so the numbers
show gateway behaviour, not real provider latency."""
import asyncio, json, random, statistics, sys, time
from pathlib import Path
import httpx
sys.path[:0] = [str(Path(__file__).parent.parent), str(Path(__file__).parent.parent / "tests")]
from llm_bridge.app import create_app
from memstore import MemoryStore

UPSTREAM_MS, N, PROMPTS, FAIL_RATE, SEED = 50, 400, 40, 0.25, 7


def upstream(stats):
    rnd = random.Random(SEED)

    async def handle(req: httpx.Request):
        b = json.loads(req.content)
        stats["calls"] += 1
        await asyncio.sleep(UPSTREAM_MS / 1000)
        if b["model"] == "gpt-primary" and rnd.random() < FAIL_RATE:
            return httpx.Response(503, json={"error": "overloaded"})
        return httpx.Response(200, json={"id": "c", "model": b["model"], "choices": [{"index": 0, "finish_reason": "stop",
                              "message": {"role": "assistant", "content": "ok"}}],
                              "usage": {"prompt_tokens": 100, "completion_tokens": 50}})
    return httpx.MockTransport(handle)


async def run(label, prompts, **kw):
    stats = {"calls": 0}
    store = MemoryStore(); await store.start(); await store.create_key("k", "bench", rpm=10**9, budget=10**9)
    app = create_app(store, "http://up", "http://up", http=httpx.AsyncClient(transport=upstream(stats)), **kw)
    lat, codes = [], []
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gw") as c:
        for p in prompts:  # sequential: one client, so numbers are per-request latency, not throughput
            t = time.perf_counter()
            r = await c.post("/v1/chat/completions", headers={"Authorization": "Bearer k"},
                             json={"model": "gpt-primary", "messages": [{"role": "user", "content": p}]})
            lat.append((time.perf_counter() - t) * 1000); codes.append(r.status_code)
    lat.sort()
    row = {"run": label, "requests": len(codes), "client_errors": sum(c >= 400 for c in codes), "upstream_calls": stats["calls"],
           "p50_ms": round(statistics.median(lat), 1), "p95_ms": round(lat[int(len(lat) * .95) - 1], 1)}
    s = (await store.usage_summary())[0]
    row.update(fallbacks=s["fallbacks"], cache_hits=s["cache_hits"], cache_hit_rate=s["cache_hit_rate"])
    print(json.dumps(row))


async def main():
    rnd = random.Random(SEED)
    pool = [f"question {i}" for i in range(PROMPTS)]
    repeated = [rnd.choice(pool) for _ in range(N)]        # 40 distinct prompts, 400 requests
    print(f"upstream sleeps {UPSTREAM_MS} ms per call; primary fails with 503 on {FAIL_RATE:.0%} of calls (seed {SEED})")
    await run("fallback off, cache off", repeated)
    await run("fallback on,  cache off", repeated, fallbacks={"gpt-primary": ["gpt-backup"]})
    await run("fallback off, cache on ", repeated, cache_ttl=300)
    await run("fallback on,  cache on ", repeated, fallbacks={"gpt-primary": ["gpt-backup"]}, cache_ttl=300)

asyncio.run(main())
