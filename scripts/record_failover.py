"""Record one failover run: the primary goes down, the breaker opens, the primary comes back.

scripts/with-services.sh python -m scripts.record_failover
writes docs/failover.json; `python -m scripts.figures` draws it. Real Redis and Postgres, in-process HTTP, the fake
upstream, no provider keys. Requests run one at a time, so the sequence is the same on every run.
"""
import asyncio
import json
import os
from pathlib import Path
import uuid

import httpx

from llm_bridge.app import create_app
from llm_bridge.store import Store
from scripts.fake_upstream import make_app

OUT = Path(__file__).parent.parent / "docs" / "failover.json"
THRESHOLD, COOLDOWN = 3, 2  # failures that open the breaker, seconds it stays open
PHASES = (("healthy", 3, 0.0), ("primary down", 7, 1.0), ("primary back", 4, 0.0))


async def run(store):
    fail, tried = {"gpt-primary": 0.0}, []

    async def note(response):
        tried.append([json.loads(response.request.content)["model"], response.status_code])

    upstream = httpx.AsyncClient(transport=httpx.ASGITransport(app=make_app(latency_ms=1, fail=fail)),
                                 event_hooks={"response": [note]})
    app = create_app(store, "http://provider", "http://provider", http=upstream, backoff_base=0,
                     fallbacks={"gpt-primary": ["gpt-backup"]}, breaker_threshold=THRESHOLD, breaker_cooldown=COOLDOWN)
    key, rows = uuid.uuid4().hex, []
    async with app.router.lifespan_context(app):
        await store.create_key(key, "record", rpm=100, budget=10)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gateway",
                                     headers={"Authorization": "Bearer " + key}) as client:
            for phase, count, rate in PHASES:
                fail["gpt-primary"] = rate
                if phase == "primary back":
                    await asyncio.sleep(COOLDOWN + 0.2)
                for _ in range(count):
                    tried.clear()
                    n = len(rows) + 1
                    r = await client.post("/v1/chat/completions", json={
                        "model": "gpt-primary", "messages": [{"role": "user", "content": f"question {n}"}]})
                    rows.append({"request": n, "phase": phase, "upstream_calls": list(tried),
                                 "client_status": r.status_code, "served_by": r.headers.get("x-gateway-served-by")})
    return {"breaker_threshold": THRESHOLD, "breaker_cooldown_s": COOLDOWN, "requests": rows}


if __name__ == "__main__":
    if not (os.getenv("TEST_DATABASE_URL") and os.getenv("TEST_REDIS_URL")):
        raise SystemExit("Run scripts/with-services.sh python -m scripts.record_failover")
    result = asyncio.run(run(Store(os.environ["TEST_REDIS_URL"], os.environ["TEST_DATABASE_URL"])))
    OUT.write_text(json.dumps(result, indent=1) + "\n")
    print(f"wrote {OUT}")
