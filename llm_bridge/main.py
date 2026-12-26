"""Process entry point: `uvicorn llm_bridge.main:app`. All settings come from environment variables."""
import json, os
import httpx
from .app import create_app
from .events import UsagePublisher
from . import telemetry
from .store import Store


def build_app(env=os.environ):
    g = env.get
    http = httpx.AsyncClient(timeout=60, limits=httpx.Limits(max_connections=int(g("MAX_UPSTREAM_CONNECTIONS", "200"))))
    publisher = UsagePublisher(g("ACTIVEMQ_HOST"), int(g("ACTIVEMQ_PORT", "61613")), g("ACTIVEMQ_USER", "admin"),
                               g("ACTIVEMQ_PASSWORD", "admin")) if g("ACTIVEMQ_HOST") else None
    app = create_app(
        Store(g("REDIS_URL", "redis://localhost:56379/0"), g("DATABASE_URL", "postgresql://bridge:bridge@localhost:55432/bridge"),
              int(g("PG_POOL_SIZE", "10"))),
        g("ANTHROPIC_BASE_URL", "https://api.anthropic.com"), g("OPENAI_BASE_URL", "https://api.openai.com"),
        g("ANTHROPIC_API_KEY", ""), g("OPENAI_API_KEY", ""),
        http=http, publisher=publisher,
        fallbacks=json.loads(g("FALLBACKS", "{}")), max_attempts=int(g("MAX_ATTEMPTS", "2")),
        cache_ttl=int(g("CACHE_TTL", "300")), upstream_timeout=float(g("UPSTREAM_TIMEOUT", "30")), admin_key=g("ADMIN_KEY", ""),
        backoff_base=float(g("BACKOFF_BASE", "0.05")), backoff_max=float(g("BACKOFF_MAX", "2")),
        breaker_threshold=int(g("BREAKER_THRESHOLD", "0")), breaker_window=int(g("BREAKER_WINDOW", "30")),
        breaker_cooldown=int(g("BREAKER_COOLDOWN", "30")),
        coalesce=g("COALESCE_MISSES", "1") == "1", fill_lease=int(g("FILL_LEASE_SECONDS", "90")))
    telemetry.setup(app, http, env)
    return app


app = build_app()  # connections open on startup, so importing this module needs no running Redis or Postgres
