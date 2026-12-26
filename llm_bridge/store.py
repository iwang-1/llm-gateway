"""Redis: Responses sessions + fixed-window rate limits. Postgres: virtual keys + usage/spend log."""
import json, time, hashlib
from psycopg_pool import AsyncConnectionPool
from redis.exceptions import WatchError
import redis.asyncio as aioredis

SCHEMA = """
CREATE TABLE IF NOT EXISTS virtual_keys (
  key_hash text PRIMARY KEY, owner text NOT NULL, rpm_limit int NOT NULL DEFAULT 60,
  budget_usd numeric NOT NULL DEFAULT 10, created_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS usage_log (
  id bigserial PRIMARY KEY, key_hash text NOT NULL, model text NOT NULL, provider text NOT NULL,
  prompt_tokens int NOT NULL, completion_tokens int NOT NULL, cost_usd numeric NOT NULL,
  latency_ms int NOT NULL, ts timestamptz NOT NULL DEFAULT now());
ALTER TABLE usage_log ADD COLUMN IF NOT EXISTS served_model text;  -- model that actually answered (differs from model after a fallback)
ALTER TABLE usage_log ADD COLUMN IF NOT EXISTS cache text;         -- 'hit' | 'miss' | 'coalesced' | NULL (not cacheable or bypassed)
CREATE INDEX IF NOT EXISTS usage_log_key ON usage_log(key_hash);
"""

BOUNDS = (10, 25, 50, 100, 250, 500, 1000, 2500)  # latency histogram bucket upper bounds, ms; one more bucket above the last
HIST_SQL = "array[" + ",".join(
    f"count(*) FILTER (WHERE latency_ms > {lo} AND latency_ms <= {hi})" for lo, hi in zip((-1,) + BOUNDS, BOUNDS)
) + f",count(*) FILTER (WHERE latency_ms > {BOUNDS[-1]})]"

SUMMARY_SQL = f"""
SELECT v.owner, u.key_hash, u.model, count(*), COALESCE(sum(prompt_tokens),0), COALESCE(sum(completion_tokens),0),
  COALESCE(sum(cost_usd),0), percentile_cont(0.5) WITHIN GROUP (ORDER BY latency_ms),
  percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms),
  count(*) FILTER (WHERE cache='hit'), count(*) FILTER (WHERE cache='miss'),
  count(*) FILTER (WHERE cache='coalesced'),
  count(*) FILTER (WHERE served_model <> u.model AND COALESCE(cache,'') NOT IN ('hit','coalesced')), {HIST_SQL}
FROM usage_log u LEFT JOIN virtual_keys v USING (key_hash)
WHERE (%s::text IS NULL OR u.key_hash = %s) AND (%s::timestamptz IS NULL OR u.ts >= %s)
  AND (%s::timestamptz IS NULL OR u.ts < %s)
GROUP BY v.owner, u.key_hash, u.model ORDER BY u.key_hash, u.model"""


def hist(ms) -> list[int]:
    """Same buckets as HIST_SQL, for the in-memory store."""
    edges = (-1,) + BOUNDS + (float("inf"),)
    return [sum(lo < x <= hi for x in ms) for lo, hi in zip(edges, edges[1:])]


def summary_row(owner, key_hash, model, n, pin, pout, usd, p50, p95, hits, misses, coalesced, fallbacks, buckets) -> dict:
    labels = [f"<={b}" for b in BOUNDS] + [f">{BOUNDS[-1]}"]
    return {"owner": owner, "key": key_hash[:12], "model": model, "requests": n,
            "prompt_tokens": int(pin), "completion_tokens": int(pout), "cost_usd": float(usd),
            "p50_latency_ms": float(p50), "p95_latency_ms": float(p95), "cache_hits": hits, "cache_misses": misses,
            "cache_coalesced": coalesced, "fallbacks": fallbacks,
            "cache_hit_rate": hits / (hits + misses + coalesced) if hits + misses + coalesced else None,
            "latency_histogram_ms": dict(zip(labels, buckets))}
# $ per 1M tokens (in, out); illustrative table, override via PRICES
PRICES = {"claude": (3.0, 15.0), "gpt": (2.5, 10.0)}


def hash_key(k: str) -> str:
    return hashlib.sha256(k.encode()).hexdigest()


def cost(model: str, pin: int, pout: int) -> float:
    pi, po = next((v for p, v in PRICES.items() if model.startswith(p)), (1.0, 1.0))
    return (pin * pi + pout * po) / 1e6


class Store:
    def __init__(self, redis_url, pg_dsn, pg_pool=10, redis_timeout=1.0):
        """redis_timeout bounds every Redis connect and command: a hung Redis must cost a second, not a request."""
        self.r = aioredis.from_url(redis_url, decode_responses=True, socket_timeout=redis_timeout,
                                   socket_connect_timeout=redis_timeout)
        self.pool = AsyncConnectionPool(pg_dsn, min_size=1, max_size=pg_pool, open=False, timeout=5,
                                        kwargs={"autocommit": True})

    async def sql(self, query, params=()):
        """Run one statement on a pooled connection; returns all rows for a SELECT, else None."""
        async with self.pool.connection() as c:
            cur = await c.execute(query, params)
            return await cur.fetchall() if cur.description else None

    async def start(self):
        await self.pool.open(wait=True)
        # CREATE ... IF NOT EXISTS still collides when replicas start together on an empty database, so take turns
        async with self.pool.connection() as c, c.transaction():
            await c.execute("SELECT pg_advisory_xact_lock(hashtext('llm_bridge.schema'))")
            await c.execute(SCHEMA)

    async def close(self):
        await self.r.aclose()
        await self.pool.close()

    async def create_key(self, key, owner, rpm=60, budget=10):
        await self.sql("INSERT INTO virtual_keys(key_hash,owner,rpm_limit,budget_usd) VALUES (%s,%s,%s,%s) "
                              "ON CONFLICT (key_hash) DO UPDATE SET rpm_limit=%s, budget_usd=%s",
                              (hash_key(key), owner, rpm, budget, rpm, budget))

    async def lookup_key(self, key):
        rows = await self.sql("SELECT owner,rpm_limit,budget_usd FROM virtual_keys WHERE key_hash=%s", (hash_key(key),))
        return rows[0] if rows else None

    async def spent(self, key):
        rows = await self.sql("SELECT COALESCE(sum(cost_usd),0) FROM usage_log WHERE key_hash=%s", (hash_key(key),))
        return float(rows[0][0])

    async def allow(self, key, rpm) -> bool:
        """Fixed 60s window; INCR+EXPIRE in one pipeline so a crash can't leave a counter without TTL."""
        w = f"rl:{hash_key(key)[:16]}:{int(time.time() // 60)}"
        async with self.r.pipeline(transaction=True) as p:
            p.incr(w); p.expire(w, 70)
            n, _ = await p.execute()
        return n <= rpm

    async def log_usage(self, key, model, provider, pin, pout, latency_ms, served_model=None, cache=None, ts=None):
        """model = what the client asked for; served_model = what answered (priced). Cache hits pass 0 tokens."""
        served_model = served_model or model
        await self.sql("INSERT INTO usage_log(key_hash,model,provider,prompt_tokens,completion_tokens,cost_usd,"
                              "latency_ms,served_model,cache,ts) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,COALESCE(%s, now()))",
                              (hash_key(key), model, provider, pin, pout, cost(served_model, pin, pout), latency_ms,
                               served_model, cache, ts))

    async def usage_summary(self, key=None, since=None, until=None) -> list[dict]:
        """Per (virtual key, requested model) totals; key=None means every key. since inclusive, until exclusive (datetimes)."""
        kh = hash_key(key) if key else None
        return [summary_row(*r) for r in await self.sql(SUMMARY_SQL, (kh, kh, since, since, until, until))]

    async def ping_pg(self): await self.sql("SELECT 1")

    async def ping_redis(self) -> bool:
        return bool(await self.r.ping())

    # per-model circuit breaker (shared across workers through Redis)
    async def breaker_open(self, model) -> bool:
        return bool(await self.r.exists(f"cb:open:{model}"))

    async def breaker_fail(self, model, threshold, window, cooldown):
        """Count a failure; at `threshold` within `window` seconds open the breaker for `cooldown` seconds.
        The counter is left at threshold-1 so the first failure after the cooldown (half-open) re-opens it."""
        k = f"cb:fail:{model}"
        async with self.r.pipeline(transaction=True) as p:
            p.incr(k); p.expire(k, window)
            n, _ = await p.execute()
        if n >= threshold:
            await self.r.set(f"cb:open:{model}", 1, ex=cooldown)
            await self.r.set(k, threshold - 1, ex=cooldown + window)

    async def breaker_ok(self, model):
        await self.r.delete(f"cb:fail:{model}")

    # exact-match response cache (values are JSON)
    async def cache_get(self, k):
        v = await self.r.get(k)
        return json.loads(v) if v else None

    async def cache_set(self, k, value, ttl):
        await self.r.set(k, json.dumps(value), ex=ttl)

    async def claim_fill(self, key, owner, seconds):
        return await self.r.set("fill:" + key, owner, nx=True, ex=seconds)

    async def finish_fill(self, key, owner, value, ttl):
        """Compare owner and publish/release atomically, even across lease expiry."""
        lease = "fill:" + key
        async with self.r.pipeline(transaction=True) as pipe:
            try:
                await pipe.watch(lease)
                if await pipe.get(lease) != owner:
                    return False
                pipe.multi()
                if value is not None:
                    pipe.set(key, json.dumps(value), ex=ttl)
                pipe.delete(lease)
                await pipe.execute()
                return True
            except WatchError:
                # The watched lease expired or changed ownership.
                return False

    # Responses API session state for providers with no server-side conversations
    async def save_session(self, rid, messages, ttl=3600):
        await self.r.set(f"resp:{rid}", json.dumps(messages), ex=ttl)

    async def load_session(self, rid):
        v = await self.r.get(f"resp:{rid}")
        return json.loads(v) if v else None
