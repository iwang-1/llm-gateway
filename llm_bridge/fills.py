"""Collapse concurrent, cacheable requests inside a worker and across workers."""
import asyncio
from typing import NamedTuple
import uuid
from redis.exceptions import RedisError


class Fill(NamedTuple):
    value: dict
    attempts: int
    status: str


class FillTimeout(Exception):
    """Another worker still owns this fill after the wait budget."""


class CacheFills:
    """One task per key on this event loop, one expiring lease in Redis.

    The loader owns provider accounting. Even if the first caller goes away,
    other waiters still get the result and a completed call is charged once.
    """

    def __init__(self, store, ttl, lease_seconds):
        self.store = store
        self.ttl = ttl
        self.lease_seconds = lease_seconds
        self._pending = {}

    async def run(self, key, load):
        task = self._pending.get(key)
        joined = task is not None
        if not joined:
            # No await between lookup and publication on the event loop.
            task = asyncio.create_task(self._fill(key, load))
            self._pending[key] = task
            task.add_done_callback(lambda done: self._finished(key, done))
        result = await asyncio.shield(task)
        if joined and result.status == "miss":
            return Fill(result.value, 0, "coalesced")
        return result

    def _finished(self, key, task):
        del self._pending[key]
        if not task.cancelled():
            task.exception()  # retrieve failures even if every waiter left

    async def close(self):
        tasks = list(self._pending.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _fill(self, key, load):
        hit = await self.store.cache_get(key)
        if hit is not None:
            return Fill(hit, 0, "hit")

        owner = uuid.uuid4().hex
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.lease_seconds
        delay = 0.005
        while not await self.store.claim_fill(key, owner, self.lease_seconds):
            # Only one waiter per worker polls Redis, even for a large burst.
            left = deadline - loop.time()
            if left <= 0:
                raise FillTimeout
            await asyncio.sleep(min(left, delay))
            delay = min(0.1, delay * 2)
            hit = await self.store.cache_get(key)
            if hit is not None:
                return Fill(hit, 0, "coalesced")

        value = None
        try:
            # The previous owner could have published between GET and SET NX.
            hit = await self.store.cache_get(key)
            if hit is not None:
                return Fill(hit, 0, "coalesced")
            value, attempts = await load()
            return Fill(value, attempts, "miss")
        finally:
            # On failure release the lease without caching an error. An
            # expired owner can neither overwrite nor unlock a newer fill.
            try:
                await self.store.finish_fill(key, owner, value, self.ttl)
            except RedisError:
                pass  # the lease expires on its own; never replace a finished answer with an error
