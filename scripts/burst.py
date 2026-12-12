"""Reproduce cold-cache fan-in with independent ASGI apps sharing test stores.

Run with scripts/with-services.sh python -m scripts.burst. HTTP is in-process.
The databases and connection pools are real. No provider credentials are used.
"""
import asyncio
from collections import Counter
from contextlib import AsyncExitStack
import json
import os
import uuid

import httpx

from llm_bridge.app import create_app
from llm_bridge.store import Store
from scripts.fake_upstream import make_app


async def run(workers, size, coalesce):
    key = uuid.uuid4().hex
    headers = {"Authorization": "Bearer " + key}
    upstream = make_app(latency_ms=200, fail={"gpt-primary": 1.0})
    payload = {"model": "gpt-primary", "messages": [{"role": "user", "content": "same question"}]}
    async with AsyncExitStack() as stack:
        clients = []
        for _ in range(workers):
            store = Store(os.environ["TEST_REDIS_URL"], os.environ["TEST_DATABASE_URL"])
            app = create_app(store, "http://provider", "http://provider",
                             http=httpx.AsyncClient(transport=httpx.ASGITransport(app=upstream)),
                             cache_ttl=60, coalesce=coalesce, backoff_base=0,
                             fallbacks={"gpt-primary": ["gpt-backup"]})
            await stack.enter_async_context(app.router.lifespan_context(app))
            client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), headers=headers,
                                       base_url="http://gateway")
            clients.append(await stack.enter_async_context(client))
        await store.create_key(key, "burst", rpm=size + 1, budget=10)
        gate = asyncio.Barrier(size)

        async def send(i):
            await gate.wait()
            r = await clients[i % workers].post("/v1/chat/completions", json=payload)
            r.raise_for_status()
            return r

        replies = await asyncio.gather(*(send(i) for i in range(size)))
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=upstream)) as observer:
            calls = (await observer.get("http://provider/_stats")).json()
        outcomes = Counter(r.headers["x-gateway-cache"] for r in replies)
        row, = await store.usage_summary(key)
        attempts = sum(int(r.headers["x-gateway-attempts"]) for r in replies)
        assert all(r.json() == replies[0].json() for r in replies)
        assert row["requests"] == size
        assert row["cache_misses"] == calls["gpt-backup"] == row["fallbacks"]
        assert row["cache_coalesced"] == outcomes["coalesced"]
        assert row["prompt_tokens"] == 100 * calls["gpt-backup"]
        assert row["completion_tokens"] == 50 * calls["gpt-backup"]
        assert sum(calls.values()) == attempts
        return {"workers": workers, "requests": size, "coalescing": coalesce,
                "provider_calls": calls, "client_results": dict(sorted(outcomes.items())),
                "usage_rows": row["requests"], "logged_tokens": row["prompt_tokens"] + row["completion_tokens"]}


async def main():
    if not (os.getenv("TEST_DATABASE_URL") and os.getenv("TEST_REDIS_URL")):
        raise SystemExit("Run scripts/with-services.sh python -m scripts.burst")
    results = [await run(4, 32, enabled) for _ in range(3) for enabled in (False, True)]
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
