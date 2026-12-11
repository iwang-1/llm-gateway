"""Redis: Responses sessions + fixed-window rate limits. Postgres: virtual keys + usage/spend log."""
import json, time, hashlib
import psycopg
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
ALTER TABLE usage_log ADD COLUMN IF NOT EXISTS cache text;         -- 'hit' | 'miss' | NULL (not cacheable or bypassed)
CREATE INDEX IF NOT EXISTS usage_log_key ON usage_log(key_hash);
"""

SUMMARY_SQL = """
SELECT v.owner, u.key_hash, u.model, count(*), COALESCE(sum(prompt_tokens),0), COALESCE(sum(completion_tokens),0),
  COALESCE(sum(cost_usd),0), percentile_cont(0.5) WITHIN GROUP (ORDER BY latency_ms),
  percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms),
  count(*) FILTER (WHERE cache='hit'), count(*) FILTER (WHERE cache='miss'),
  count(*) FILTER (WHERE served_model <> u.model AND cache IS DISTINCT FROM 'hit')
FROM usage_log u LEFT JOIN virtual_keys v USING (key_hash)
WHERE (%s::text IS NULL OR u.key_hash = %s) GROUP BY v.owner, u.key_hash, u.model ORDER BY u.key_hash, u.model"""


def summary_row(owner, key_hash, model, n, pin, pout, usd, p50, p95, hits, misses, fallbacks) -> dict:
    return {"owner": owner, "key": key_hash[:12], "model": model, "requests": n,
            "prompt_tokens": int(pin), "completion_tokens": int(pout), "cost_usd": float(usd),
            "p50_latency_ms": float(p50), "p95_latency_ms": float(p95), "cache_hits": hits, "cache_misses": misses,
            "cache_hit_rate": hits / (hits + misses) if hits + misses else None, "fallbacks": fallbacks}
# $ per 1M tokens (in, out); illustrative table, override via PRICES
PRICES = {"claude": (3.0, 15.0), "gpt": (2.5, 10.0)}


def hash_key(k: str) -> str:
    return hashlib.sha256(k.encode()).hexdigest()


def cost(model: str, pin: int, pout: int) -> float:
    pi, po = next((v for p, v in PRICES.items() if model.startswith(p)), (1.0, 1.0))
    return (pin * pi + pout * po) / 1e6


class Store:
    def __init__(self, redis_url, pg_dsn):
        self.r = aioredis.from_url(redis_url, decode_responses=True)
        self.pg_dsn = pg_dsn
        self.pg = None

    async def start(self):
        self.pg = await psycopg.AsyncConnection.connect(self.pg_dsn, autocommit=True)
        await self.pg.execute(SCHEMA)

    async def close(self):
        await self.r.aclose()
        await self.pg.close()

    async def create_key(self, key, owner, rpm=60, budget=10):
        await self.pg.execute("INSERT INTO virtual_keys(key_hash,owner,rpm_limit,budget_usd) VALUES (%s,%s,%s,%s) "
                              "ON CONFLICT (key_hash) DO UPDATE SET rpm_limit=%s, budget_usd=%s",
                              (hash_key(key), owner, rpm, budget, rpm, budget))

    async def lookup_key(self, key):
        cur = await self.pg.execute("SELECT owner,rpm_limit,budget_usd FROM virtual_keys WHERE key_hash=%s",
                                    (hash_key(key),))
        return await cur.fetchone()

    async def spent(self, key):
        cur = await self.pg.execute("SELECT COALESCE(sum(cost_usd),0) FROM usage_log WHERE key_hash=%s", (hash_key(key),))
        return float((await cur.fetchone())[0])

    async def allow(self, key, rpm) -> bool:
        """Fixed 60s window; INCR+EXPIRE in one pipeline so a crash can't leave a counter without TTL."""
        w = f"rl:{hash_key(key)[:16]}:{int(time.time() // 60)}"
        async with self.r.pipeline(transaction=True) as p:
            p.incr(w); p.expire(w, 70)
            n, _ = await p.execute()
        return n <= rpm

    async def log_usage(self, key, model, provider, pin, pout, latency_ms, served_model=None, cache=None):
        """model = what the client asked for; served_model = what answered (priced). Cache hits pass 0 tokens."""
        served_model = served_model or model
        await self.pg.execute("INSERT INTO usage_log(key_hash,model,provider,prompt_tokens,completion_tokens,cost_usd,"
                              "latency_ms,served_model,cache) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                              (hash_key(key), model, provider, pin, pout, cost(served_model, pin, pout), latency_ms,
                               served_model, cache))

    async def usage_summary(self, key=None) -> list[dict]:
        """Per (virtual key, requested model) totals; key=None means every key."""
        kh = hash_key(key) if key else None
        cur = await self.pg.execute(SUMMARY_SQL, (kh, kh))
        return [summary_row(*r) for r in await cur.fetchall()]

    # exact-match response cache (values are JSON)
    async def cache_get(self, k):
        v = await self.r.get(k)
        return json.loads(v) if v else None

    async def cache_set(self, k, value, ttl):
        await self.r.set(k, json.dumps(value), ex=ttl)

    # Responses API session state for providers with no server-side conversations
    async def save_session(self, rid, messages, ttl=3600):
        await self.r.set(f"resp:{rid}", json.dumps(messages), ex=ttl)

    async def load_session(self, rid):
        v = await self.r.get(f"resp:{rid}")
        return json.loads(v) if v else None
