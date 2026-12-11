# llm-gateway

[![CI](https://github.com/iwang-1/llm-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/iwang-1/llm-gateway/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

A small LLM gateway in FastAPI. Clients talk to it in OpenAI or Anthropic format with a virtual key. It routes each request to an Anthropic or OpenAI-compatible upstream by model name, retries on a fallback model when the upstream fails, caches repeated requests, and logs tokens, cost and latency per key.

## Endpoints

| Endpoint | What it does |
|---|---|
| `POST /v1/chat/completions` | OpenAI chat. `claude*` models are translated to Anthropic and back; streaming works for Claude models. |
| `POST /v1/responses` | OpenAI Responses API on any provider. `previous_response_id` history is kept in Redis (1h TTL). |
| `POST /v1/messages` | Anthropic Messages. Claude models pass through unchanged; other models are served through the OpenAI path. |
| `GET /v1/usage/summary` | Read-only usage per model for the calling key. With the admin key, every key. |

Responses carry `x-gateway-served-by` (the model that answered), `x-gateway-attempts` and `x-gateway-cache` (`hit`, `miss`, `bypass` or `none`).

## Other features

- **Translation:** system-prompt hoisting, tool/function calling both ways, parallel tool results merged into one Anthropic user turn, streamed `input_json_delta` -> OpenAI tool-call deltas.
- **Virtual keys:** hashed in Postgres with per-key RPM (Redis fixed window) and a USD budget. Every call is logged to `usage_log`.
- **MCP client + agent loop:** JSON-RPC tool listing and calls with bearer or OAuth client-credentials auth; tool errors go back to the model instead of aborting the loop.

## Provider fallback

`fallbacks={"claude-a": ["claude-b", "gpt-4o"]}` (env `FALLBACKS` as JSON). If the upstream times out, cannot be reached, returns 429 or returns 5xx, the gateway tries the next model in the list. `max_attempts` (default 2, env `MAX_ATTEMPTS`) caps the tries per request, primary included. Other 4xx errors are returned at once, because the fallback would reject them too. If every attempt fails, the last error is returned. The usage log records the requested model, the model that answered, and the cost is priced on the one that answered.

## Response cache

Set `cache_ttl` seconds (env `CACHE_TTL`, default 300 in `llm_bridge.main`; off when you call `create_app` without it). Non-streaming requests are cached in Redis under a hash of the key, model, messages and all other parameters, so a different temperature is a different entry. Only successful responses are cached. Send `Cache-Control: no-cache` to skip the cache for one request (it is neither read nor written). A hit is logged with 0 tokens and 0 cost, so budgets are not charged for it.

## Usage summary

`GET /v1/usage/summary` with `Authorization: Bearer <virtual key>` returns one row per requested model: requests, prompt and completion tokens, cost, p50 and p95 latency, cache hits, misses and hit rate, and fallback count. Latency includes cache hits. Set `admin_key` (env `ADMIN_KEY`) to let that bearer read every key.

## Measured behaviour

`python scripts/bench.py` sends 400 sequential requests (40 distinct prompts) through the gateway to a fake upstream that sleeps 50 ms per call, and fails 25% of calls to the primary model with 503 (fixed seed). No network, no real provider. Output of one run:

| Run | Client errors | Upstream calls | p50 ms | p95 ms | Cache hit rate |
|---|---|---|---|---|---|
| fallback off, cache off | 112 | 400 | 52.7 | 55.2 | n/a |
| fallback on, cache off | 0 | 512 | 54.9 | 107.7 | n/a |
| fallback off, cache on | 19 | 59 | 0.4 | 52.7 | 89.5% |
| fallback on, cache on | 0 | 55 | 0.5 | 54.8 | 90.0% |

Reading it: with the fallback on, the 112 requests that would have failed were answered by the backup, at the cost of 112 extra upstream calls and about twice the latency for those requests (the failed try plus the retry). With the cache on, 341 of 400 requests did not reach the upstream. Error and call counts repeat exactly on every run; latencies move by a few ms. The sleep is simulated, so the cache numbers show gateway overhead against a 50 ms upstream, not real provider latency.

## Run the tests

```sh
python -m venv .venv && .venv/bin/pip install fastapi uvicorn httpx "redis>=5" "psycopg[binary]" pytest pytest-asyncio fakeredis
.venv/bin/python -m pytest              # in-memory variants always run
docker compose up -d                    # postgres :55432, redis :56379
REQUIRE_SERVICES=1 .venv/bin/python -m pytest   # also runs the Redis + Postgres variants, fails if they are down
```

Every test runs twice: against fakeredis plus an in-memory usage log (`tests/memstore.py`), and against the real Redis and Postgres. Without `REQUIRE_SERVICES` the real-service variants skip when the services are not reachable. CI sets it, so they must run there. Upstream failures, timeouts and 429s come from a scripted fake transport (`Flaky` in `tests/conftest.py`), so they are deterministic.

## Limits

- Tested only against fake upstreams; never run against live Anthropic or OpenAI APIs.
- Streaming requests are not cached and do not fall back. Streamed calls are not written to the usage log.
- Fallback does not wait or back off between tries, and ignores `Retry-After`. There is no circuit breaker, so a down primary is tried first on every request.
- The cache matches exactly. Different wording or parameter order in `messages` is a miss. Cached answers to non-zero-temperature requests are replayed as they were.
- Usage summary covers all time, with no date filter. p50/p95 are computed in Postgres over every logged request, cache hits included.
- The price table is illustrative. Rate limiting is a fixed window, not a sliding one. Single process, no deployment setup.
- Responses and chat share cache entries for the same translated request.
