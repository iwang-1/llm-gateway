"""Cold bursts, independent workers, cancellation and Redis lease fencing."""
import asyncio

import pytest

from llm_bridge.fills import CacheFills, FillTimeout
from memstore import MemoryStore


H = {"Authorization": "Bearer sk-test"}
CHAT = {"model": "gpt-a", "messages": [{"role": "user", "content": "hi"}]}


async def burst(client, size, monkeypatch, path="/v1/chat/completions", body=CHAT):
    # Synchronize *after* key, budget and RPM checks. No timing assumptions
    # about the speed of Redis, Postgres or the upstream.
    ready = asyncio.Barrier(size)
    original = CacheFills.run

    async def enter(self, key, load):
        await asyncio.wait_for(ready.wait(), timeout=10)
        return await original(self, key, load)

    with monkeypatch.context() as patch:
        patch.setattr(CacheFills, "run", enter)
        return await asyncio.gather(*(client.post(path, json=body, headers=H) for _ in range(size)))


async def test_one_fallback_charge_per_burst(make_env, monkeypatch):
    async with make_env(cache_ttl=30, rpm=34, fallbacks={"gpt-a": ["claude-b"]}) as (c, store, _, flaky):
        flaky.script["gpt-a"] = ["503"]
        replies = await burst(c, 32, monkeypatch)
        assert flaky.hits == ["gpt-a", "claude-b"]
        assert all(r.status_code == 200 and r.json() == replies[0].json() for r in replies)
        assert all(r.headers["x-gateway-served-by"] == "claude-b" for r in replies)
        assert sorted(r.headers["x-gateway-attempts"] for r in replies) == ["0"] * 31 + ["2"]
        assert sorted(r.headers["x-gateway-cache"] for r in replies) == ["coalesced"] * 31 + ["miss"]
        warm = await c.post("/v1/chat/completions", json=CHAT, headers=H)
        assert warm.headers["x-gateway-cache"] == "hit"
        row, = await store.usage_summary()
        assert row["requests"] == 33 and row["fallbacks"] == 1
        assert row["cache_coalesced"] == 31 and row["cache_hit_rate"] == pytest.approx(1 / 33)
        assert (row["prompt_tokens"], row["completion_tokens"]) == (100, 50)
        assert row["cost_usd"] == pytest.approx((3 * 100 + 15 * 50) / 1e6)


async def test_no_negative_cache_or_orphaned_lease(make_env, monkeypatch):
    async with make_env(cache_ttl=30, rpm=20) as (c, store, _, flaky):
        flaky.script["gpt-a"] = ["503"]
        assert {r.status_code for r in await burst(c, 8, monkeypatch)} == {503}
        assert flaky.hits == ["gpt-a"]
        assert await store.usage_summary() == []
        assert not await store.r.keys("fill:*")
        assert (await c.post("/v1/chat/completions", json=CHAT, headers=H)).status_code == 200
        assert len(flaky.hits) == 2


async def test_responses_share_only_provider_work(make_env, monkeypatch):
    async with make_env(cache_ttl=30) as (c, store, _, flaky):
        replies = await burst(c, 3, monkeypatch, "/v1/responses", {"model": "gpt-a", "input": "hi"})
        ids = {r.json()["id"] for r in replies}
        assert len(ids) == 3 and len(flaky.hits) == 1
        for rid in ids:
            assert len(await store.load_session(rid)) == 2


async def test_request_variants_and_bypass_do_not_join(make_env):
    async with make_env(cache_ttl=30, rpm=10) as (c, store, _, flaky):
        await store.create_key("second", "owner")
        variants = [(CHAT, H), ({**CHAT, "temperature": 0.1}, H), (CHAT, {"Authorization": "Bearer second"}),
                    (CHAT, {**H, "Cache-Control": "no-cache"}), (CHAT, {**H, "Cache-Control": "no-cache"})]
        replies = await asyncio.gather(*(c.post("/v1/chat/completions", json=body, headers=headers)
                                         for body, headers in variants))
        assert len(flaky.hits) == 5
        assert [r.headers["x-gateway-cache"] for r in replies] == ["miss"] * 3 + ["bypass"] * 2


async def test_distinct_workers_share_one_lease_and_fence_expired_owner(make_env, monkeypatch):
    async with make_env() as (_, store, _, _):
        first, second = CacheFills(store, 30, 10), CacheFills(store, 30, 10)
        claimed = asyncio.Event()
        contended = asyncio.Event()
        original = store.claim_fill

        async def observe(*args):
            ok = await original(*args)
            if not ok:
                contended.set()
            return ok

        monkeypatch.setattr(store, "claim_fill", observe)
        calls = []

        async def load():
            calls.append(1)
            claimed.set()
            await asyncio.wait_for(contended.wait(), timeout=5)
            return {"answer": 42}, 1

        writer = asyncio.create_task(first.run("item", load))
        await asyncio.wait_for(claimed.wait(), timeout=5)
        reader = await second.run("item", load)
        assert (await writer).status == "miss"
        assert reader.status == "coalesced" and reader.value == {"answer": 42}
        assert calls == [1]

        assert await store.claim_fill("next", "old", 10)
        await store.r.pexpire("fill:next", 0)
        assert await store.claim_fill("next", "new", 10)
        assert not await store.finish_fill("next", "old", {"wrong": 1}, 30)
        assert await store.r.get("fill:next") == "new"
        assert await store.cache_get("next") is None
        assert await store.finish_fill("next", "new", {"right": 2}, 30)
        assert await store.cache_get("next") == {"right": 2}


async def test_cancelled_caller_does_not_cancel_shared_fill():
    store = MemoryStore()
    fills = CacheFills(store, 30, 10)
    started, release = asyncio.Event(), asyncio.Event()

    async def load():
        started.set()
        await release.wait()
        return {"ok": True}, 1

    owner = asyncio.create_task(fills.run("a", load))
    await asyncio.wait_for(started.wait(), timeout=2)
    waiter = asyncio.create_task(fills.run("a", load))
    owner.cancel()
    with pytest.raises(asyncio.CancelledError):
        await owner
    release.set()
    assert (await waiter).status == "coalesced"
    assert (await fills.run("a", load)).status == "hit"
    await fills.close()
    await store.close()


async def test_shutdown_releases_claim_without_publishing():
    store = MemoryStore()
    fills = CacheFills(store, 30, 10)
    started = asyncio.Event()

    async def hang():
        started.set()
        await asyncio.Event().wait()

    waiter = asyncio.create_task(fills.run("x", hang))
    await asyncio.wait_for(started.wait(), timeout=2)
    await fills.close()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    assert await store.r.dbsize() == 0
    await store.close()


async def test_wait_is_bounded_if_a_different_worker_retains_the_lease():
    store = MemoryStore()
    await store.claim_fill("held", "another", 30)
    with pytest.raises(FillTimeout):
        await CacheFills(store, 10, 1).run("held", lambda: pytest.fail("duplicate load"))
    assert await store.r.get("fill:held") == "another"
    await store.close()
