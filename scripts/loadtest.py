"""Load test: real uvicorn gateway process + real Redis/Postgres (docker compose up -d) + a fake upstream process.
No network, no provider keys. Each scenario restarts the gateway, empties Redis and the usage log, warms up, then sends
N requests at a fixed concurrency and records throughput, latency percentiles, error rate and upstream calls.
scripts/with-services.sh python scripts/loadtest.py [--requests 2000] [--concurrency 32] [--out docs/loadtest]"""
import argparse, asyncio, json, os, platform, statistics, subprocess, sys, time
from pathlib import Path
import httpx, psycopg, redis

ROOT = Path(__file__).parent.parent
GW, UP = 18080, 18081
REDIS, PG = os.getenv("TEST_REDIS_URL"), os.getenv("TEST_DATABASE_URL")
FB = json.dumps({"gpt-primary": ["gpt-backup"]})
PROMPTS = 200  # distinct prompts; requests draw from them round-robin, so a warm cache can answer (N-200)/N of them

# name, workload, primary failure rate, gateway env
SCENARIOS = [
    ("baseline (no fallback, no cache)", "chat", 0.25, {}),
    ("fallback", "chat", 0.25, {"FALLBACKS": FB}),
    ("cache", "chat", 0.25, {"CACHE_TTL": "300"}),
    ("fallback + cache", "chat", 0.25, {"FALLBACKS": FB, "CACHE_TTL": "300"}),
    ("stream, no fallback", "stream", 0.25, {}),
    ("stream, fallback", "stream", 0.25, {"FALLBACKS": FB}),
    ("primary down, fallback", "chat", 1.0, {"FALLBACKS": FB}),
    ("primary down, fallback + breaker", "chat", 1.0, {"FALLBACKS": FB, "BREAKER_THRESHOLD": "5"}),
]


def spawn(args, env=None, cwd=ROOT):
    return subprocess.Popen([sys.executable, *args], env={**os.environ, "REDIS_URL": REDIS, "DATABASE_URL": PG, "OPENAI_API_KEY": "", "ANTHROPIC_API_KEY": "", **(env or {})}, cwd=cwd)


def wait_up(url):
    for _ in range(150):
        try:
            return httpx.get(url, timeout=1)
        except httpx.TransportError:
            time.sleep(0.1)
    raise RuntimeError(url + " did not come up")


def reset_state():
    redis.Redis.from_url(REDIS).flushdb()
    with psycopg.connect(PG, autocommit=True) as c:
        c.execute("TRUNCATE usage_log, virtual_keys")
        c.execute("INSERT INTO virtual_keys(key_hash,owner,rpm_limit,budget_usd) VALUES (encode(sha256('loadtest'::bytea),'hex'),'loadtest',1000000000,1000000000)")


def pct(xs, q): return xs[min(len(xs) - 1, int(q * len(xs)))]


async def one(c, workload, i):
    body = {"model": "gpt-primary", "messages": [{"role": "user", "content": f"question {i % PROMPTS}"}]}
    t = time.perf_counter()
    try:
        if workload == "stream":
            async with c.stream("POST", "/v1/chat/completions", json={**body, "stream": True}) as r:
                lines = [l async for l in r.aiter_lines() if l.startswith("data: ")]
            code = r.status_code if r.status_code != 200 else (200 if lines and lines[-1] == "data: [DONE]" else 599)
        else:
            code = (await c.post("/v1/chat/completions", json=body)).status_code
    except httpx.HTTPError:
        code = 598
    return (time.perf_counter() - t) * 1000, code


async def drive(workload, n, conc, offset=0):
    q, out = iter(range(offset, offset + n)), []
    async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{GW}", headers={"Authorization": "Bearer loadtest"},
                                 limits=httpx.Limits(max_connections=conc), timeout=60) as c:
        async def worker():
            for i in q:
                out.append(await one(c, workload, i))
        t = time.perf_counter()
        await asyncio.gather(*[worker() for _ in range(conc)])
        return out, time.perf_counter() - t


def run_scenario(name, workload, fail_rate, env, n, conc, latency_ms):
    up = spawn(["scripts/fake_upstream.py", "--port", str(UP), "--latency-ms", str(latency_ms), "--fail", f"gpt-primary={fail_rate}"])
    reset_state()
    gw = spawn(["-m", "uvicorn", "llm_bridge.main:app", "--port", str(GW), "--log-level", "warning"],
               {"OPENAI_BASE_URL": f"http://127.0.0.1:{UP}", "ANTHROPIC_BASE_URL": f"http://127.0.0.1:{UP}", "CACHE_TTL": "0", **env})
    try:
        wait_up(f"http://127.0.0.1:{UP}/_stats"); wait_up(f"http://127.0.0.1:{GW}/docs")
        asyncio.run(drive(workload, 100, conc, offset=10**6))      # warm-up: connections, imports, first query plans
        reset_state(); httpx.post(f"http://127.0.0.1:{UP}/_reset")
        gw.terminate(); gw.wait(10)                                # restart so breaker and cache state start empty too
        gw = spawn(["-m", "uvicorn", "llm_bridge.main:app", "--port", str(GW), "--log-level", "warning"],
                   {"OPENAI_BASE_URL": f"http://127.0.0.1:{UP}", "ANTHROPIC_BASE_URL": f"http://127.0.0.1:{UP}", "CACHE_TTL": "0", **env})
        wait_up(f"http://127.0.0.1:{GW}/docs")
        res, dur = asyncio.run(drive(workload, n, conc))
        calls = httpx.get(f"http://127.0.0.1:{UP}/_stats").json()
        rows = httpx.get(f"http://127.0.0.1:{GW}/v1/usage/summary", headers={"Authorization": "Bearer loadtest"}).json()["rows"]
    finally:
        for p in (gw, up):
            p.terminate(); p.wait(10)
    lat = sorted(x[0] for x in res)
    codes = {}
    for _, c in res: codes[c] = codes.get(c, 0) + 1
    errs = sum(v for k, v in codes.items() if k != 200)
    r = rows[0] if rows else {}
    return {"scenario": name, "workload": workload, "primary_failure_rate": fail_rate, "requests": n, "concurrency": conc,
            "duration_s": round(dur, 3), "throughput_rps": round(n / dur, 1),
            "latency_ms": {"p50": round(pct(lat, .5), 1), "p95": round(pct(lat, .95), 1), "p99": round(pct(lat, .99), 1), "max": round(lat[-1], 1)},
            "errors": errs, "error_rate": round(errs / n, 4), "status_codes": {str(k): v for k, v in sorted(codes.items())},
            "upstream_calls": calls, "upstream_calls_total": sum(calls.values()),
            "gateway_summary": {k: r.get(k) for k in ("requests", "fallbacks", "cache_hits", "cache_misses")}, "gateway_env": env}


def median_of(runs):
    """One summary row: the median of each metric over the repeats (all repeats stay in the JSON as `runs`)."""
    m = lambda f: statistics.median(f(r) for r in runs)
    first = runs[0]
    return {"scenario": first["scenario"], "runs": runs, "median": {
        "throughput_rps": round(m(lambda r: r["throughput_rps"]), 1),
        "throughput_rps_range": [min(r["throughput_rps"] for r in runs), max(r["throughput_rps"] for r in runs)],
        "p50": round(m(lambda r: r["latency_ms"]["p50"]), 1), "p95": round(m(lambda r: r["latency_ms"]["p95"]), 1),
        "p99": round(m(lambda r: r["latency_ms"]["p99"]), 1), "error_rate": m(lambda r: r["error_rate"]),
        "upstream_calls_total": m(lambda r: r["upstream_calls_total"]), "fallbacks": m(lambda r: r["gateway_summary"]["fallbacks"]),
        "cache_hits": m(lambda r: r["gateway_summary"]["cache_hits"])}}


def table(meta, results):
    h = ("| Scenario | Req/s (min-max) | p50 ms | p95 ms | p99 ms | Error rate | Upstream calls | Fallbacks | Cache hits |\n"
         "|---|---|---|---|---|---|---|---|---|\n")
    for r in results:
        m = r["median"]
        h += (f"| {r['scenario']} | {m['throughput_rps']} ({m['throughput_rps_range'][0]}-{m['throughput_rps_range'][1]}) | {m['p50']} | {m['p95']} "
              f"| {m['p99']} | {m['error_rate']:.2%} | {m['upstream_calls_total']:.0f} | {m['fallbacks']:.0f} | {m['cache_hits']:.0f} |\n")
    return (f"Load test: {meta['requests']} requests per run at concurrency {meta['concurrency']}, {PROMPTS} distinct prompts, fake upstream "
            f"sleeping {meta['upstream_latency_ms']} ms per call, median of {meta['repeats']} runs per row. Primary model failure rate is 25% "
            f"(100% in the last two rows). Raw data: results.json.\n\n" + h)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--requests", type=int, default=2000)
    ap.add_argument("--concurrency", type=int, default=32)
    ap.add_argument("--upstream-latency-ms", type=float, default=50)
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--out", default="docs/loadtest")
    a = ap.parse_args()
    if not (REDIS and PG):
        ap.error("run with scripts/with-services.sh, the load test resets both test stores")
    sys.path.insert(0, str(ROOT))
    from llm_bridge.store import SCHEMA
    with psycopg.connect(PG, autocommit=True) as conn:
        conn.execute(SCHEMA)
    meta = {"date": time.strftime("%Y-%m-%d"), "requests": a.requests, "concurrency": a.concurrency, "repeats": a.repeats, "loadavg_start": os.getloadavg(),
            "upstream_latency_ms": a.upstream_latency_ms, "python": platform.python_version(), "platform": platform.platform(),
            "machine": platform.machine(), "cpus": os.cpu_count(), "gateway": "1 uvicorn worker", "redis": "7-alpine (docker)",
            "postgres": "16-alpine (docker)", "git_commit": subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True, cwd=ROOT).stdout.strip()}
    results = []
    for s in SCENARIOS:
        print("running", s[0], flush=True)
        runs = [run_scenario(*s, a.requests, a.concurrency, a.upstream_latency_ms) for _ in range(a.repeats)]
        results.append(median_of(runs))
        print(json.dumps(results[-1]["median"]), flush=True)
    meta["loadavg_end"] = os.getloadavg()
    out = ROOT / a.out; out.mkdir(parents=True, exist_ok=True)
    (out / "results.json").write_text(json.dumps({"meta": meta, "results": results}, indent=2) + "\n")
    (out / "results.md").write_text(table(meta, results))
    print(table(meta, results))
