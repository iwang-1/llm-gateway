"""Stand-in for Store without Postgres or Redis servers: fakeredis for Redis, a list for the usage log.
Same interface as llm_bridge.store.Store; the real one is exercised in CI against docker-compose services."""
import time
import fakeredis
from datetime import datetime
from llm_bridge.store import Store, hash_key, cost, summary_row, hist


def pct(xs, q):  # same as Postgres percentile_cont
    xs = sorted(xs)
    i = (len(xs) - 1) * q
    lo = int(i)
    return xs[lo] + (xs[min(lo + 1, len(xs) - 1)] - xs[lo]) * (i - lo)


class MemoryStore(Store):
    def __init__(self):
        self.r = fakeredis.FakeAsyncRedis(decode_responses=True)
        self.keys, self.log = {}, []

    async def start(self): pass
    async def ping_pg(self): pass
    async def close(self): await self.r.aclose()

    async def create_key(self, key, owner, rpm=60, budget=10):
        self.keys[hash_key(key)] = (owner, rpm, budget)

    async def lookup_key(self, key):
        return self.keys.get(hash_key(key))

    async def spent(self, key):
        return sum(r["cost"] for r in self.log if r["kh"] == hash_key(key))

    async def log_usage(self, key, model, provider, pin, pout, latency_ms, served_model=None, cache=None, ts=None):
        served_model = served_model or model
        self.log.append(dict(kh=hash_key(key), model=model, provider=provider, pin=pin, pout=pout, ms=latency_ms,
                             served=served_model, cache=cache, cost=cost(served_model, pin, pout), ts=ts.timestamp() if ts else time.time()))

    async def usage_summary(self, key=None, since=None, until=None):
        groups = {}
        for r in self.log:
            if (key is None or r["kh"] == hash_key(key)) and (since is None or r["ts"] >= since.timestamp()) \
                    and (until is None or r["ts"] < until.timestamp()):
                groups.setdefault((r["kh"], r["model"]), []).append(r)
        out = []
        for (kh, model), rs in sorted(groups.items()):
            ms = [r["ms"] for r in rs]
            out.append(summary_row(self.keys.get(kh, (None,))[0], kh, model, len(rs), sum(r["pin"] for r in rs),
                                   sum(r["pout"] for r in rs), sum(r["cost"] for r in rs), pct(ms, .5), pct(ms, .95),
                                   sum(r["cache"] == "hit" for r in rs), sum(r["cache"] == "miss" for r in rs),
                                   sum(r["cache"] == "coalesced" for r in rs),
                                   sum(r["served"] != r["model"] and r["cache"] not in ("hit", "coalesced")
                                       for r in rs), hist(ms)))
        return out
