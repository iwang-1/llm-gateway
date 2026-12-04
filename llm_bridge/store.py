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
"""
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

    async def log_usage(self, key, model, provider, pin, pout, latency_ms):
        await self.pg.execute("INSERT INTO usage_log(key_hash,model,provider,prompt_tokens,completion_tokens,cost_usd,latency_ms)"
                              " VALUES (%s,%s,%s,%s,%s,%s,%s)",
                              (hash_key(key), model, provider, pin, pout, cost(model, pin, pout), latency_ms))

    # Responses API session state for providers with no server-side conversations
    async def save_session(self, rid, messages, ttl=3600):
        await self.r.set(f"resp:{rid}", json.dumps(messages), ex=ttl)

    async def load_session(self, rid):
        v = await self.r.get(f"resp:{rid}")
        return json.loads(v) if v else None
