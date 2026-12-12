# llm-gateway

[![CI](https://github.com/iwang-1/llm-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/iwang-1/llm-gateway/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

A small LLM gateway in FastAPI. Clients talk to it in OpenAI Chat, OpenAI Responses or Anthropic Messages format with a virtual key. It routes each request to an Anthropic or OpenAI-compatible upstream by model name, fails over to other models when an upstream is down or slow, caches exact repeats, and logs tokens, cost and latency per key in Postgres.

It has only been run against fake upstreams. No real provider was called and no provider key was used. It is a systems project with test and load-test evidence, not a production gateway.

## One fallback for a burst of identical requests

What happens if 32 clients ask the same question before any response is cached?
In this [experiment](scripts/burst.py), four independent FastAPI instances share
Redis and Postgres. The simulated primary always returns 503 and the backup
answers after a delay. Both configurations start cold and use the same cache TTL.

| 32 simultaneous requests | Ordinary cache | Shared cache fill |
|---|---:|---:|
| Failed primary calls | 32 | 1 |
| Successful backup calls | 32 | 1 |
| Successful client responses | 32 | 32 |
| Usage rows written | 32 | 32 |
| Simulated tokens counted | 4,800 | 150 |

All [three paired runs](docs/loadtest/burst.json) produced these counts. The
apps have independent connection pools and share one event loop. HTTP travels
in process. The databases run in containers. The result measures work avoided
when the same key and prompt arrive together. It makes no provider latency claim.

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements-dev.txt
scripts/with-services.sh python -m scripts.burst
```

### How concurrent requests share an answer

1. Each caller passes its own key, rate and spending checks. Only cacheable,
   non-streaming requests with the same virtual key, API namespace and canonical
   request join the same fill.
2. The first caller starts a task. Local waiters share it. Cancelling a waiter
   leaves the task running for everyone else.
3. One worker takes an expiring Redis lease and rechecks the cache. The owner
   runs the fallback sequence. Other workers poll once per worker and key,
   with intervals increasing from 5 to 100 ms.
4. The owner records the provider usage once. A watched Redis transaction
   publishes the answer and releases the lease only if ownership still matches.
   Waiting callers log zero tokens and receive `x-gateway-cache: coalesced`.
   Each Responses API caller gets a separate response ID.

A crashed worker's lease expires. An unusually slow provider call can outlive
its lease, allowing another call to start. The old worker cannot overwrite
the newer fill. A completed call can still incur a charge if its original
client leaves. Failed fills are never cached. Other workers may retry a
failed fill, and a waiter still blocked at its deadline receives HTTP 504.

## Results at a glance

- **Tests:** 128 tests passed in the full suite, including in-memory and Redis 7 / Postgres 16 variants. CI sets `REQUIRE_SERVICES=1`, so the real-service variants cannot silently skip.
- **Failover:** with the primary model returning 503 on 25% of calls, the client error rate went from **25.00% to 0.00%** over 2,000 requests (500 requests served by the backup, 500 extra upstream calls). Streaming requests behave the same way. See [load test](#load-test).
- **Cache:** 200 distinct prompts over 2,000 requests gave **1,800 hits and 250 upstream calls** (the 50 extra are fallbacks for failed misses).
- **Circuit breaker:** with the primary down completely, upstream calls fell from **4,000 to 2,032** for the same 2,000 requests, and median throughput from the three runs rose from 177.7 to 433.3 requests/s (p50 143.4 ms to 61.0 ms).
- **Honest caveat:** latency and throughput figures were measured on a laptop that was also running other heavy jobs (load average 37 at the start of the final run). Call counts, error rates and hit counts repeat exactly; throughput and latency do not. The raw runs show the spread.

## Architecture

```mermaid
flowchart LR
    C[client<br/>OpenAI or Anthropic format] -->|virtual key| A[auth: key lookup, RPM, budget]
    A --> K{cache lookup<br/>exact match}
    K -->|hit| R[response]
    K -->|miss| S{fill owner?}
    S -->|yes| F[failover loop]
    S -->|no| W[wait for result] --> R
    F -->|skip open breakers<br/>backoff + Retry-After| P1[primary model]
    F --> P2[fallback models]
    P1 & P2 --> T[translate Anthropic and OpenAI]
    T --> L[usage log + cache write]
    L --> R
    A -.-> RD[(Redis)]
    K -.-> RD
    F -.->|breaker state| RD
    A -.-> PG[(Postgres)]
    L -.-> PG
```

- **Redis** holds the response cache, the fixed-window rate limit counters, the circuit breaker state and the Responses API conversation history (1 hour).
- **Postgres** holds hashed virtual keys and the `usage_log` table (one row per answered request, with requested model, served model, tokens, cost, latency and cache outcome). Access goes through a connection pool.
- `llm_bridge/app.py` has the endpoints and the failover loop, `translate.py` the format conversions, `store.py` the two stores, `mcp.py` an MCP client and agent loop.

### Failover rules

1. Candidates are the requested model followed by its configured fallbacks. Models whose breaker is open are skipped. If all are open, the requested model is tried anyway so it can recover.
2. At most `max_attempts` models are tried (default 2, primary included).
3. Timeouts, connection errors, 429 and 5xx move on to the next candidate. Other 4xx responses are returned at once, because the next model would reject them too.
4. Between tries the gateway sleeps a full-jitter backoff (uniform between 0 and `backoff_base * 2^(try-1)`, capped at `backoff_max`). If the upstream sent a numeric `Retry-After` that is longer, it sleeps that long instead, never more than `backoff_max`. It does not sleep after the last try.
5. Streaming requests use the same loop until the first chunk arrives. After the first chunk the provider is fixed. A later failure ends the stream with an `upstream_error` event and no `[DONE]`, so the client can tell the stream is incomplete. An incomplete stream is not logged as a finished call and not cached.

### Circuit breaker

Per model, state in Redis (shared by all workers). `breaker_threshold` retryable failures within `breaker_window` seconds open the breaker for `breaker_cooldown` seconds. After the cooldown the next request is a probe: one more failure re-opens it, a success clears the count. Client errors (4xx other than 429) are not counted. Off by default (`breaker_threshold=0`).

## Quickstart

Requirements: Python 3.12 or newer, Docker for Redis and Postgres.

```sh
git clone https://github.com/iwang-1/llm-gateway.git
cd llm-gateway
python -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements-dev.txt
docker compose up -d --wait        # postgres :55432, redis :56379
```

Run the gateway against a local fake upstream (no keys, no network):

```sh
.venv/bin/python scripts/fake_upstream.py --port 18081 --fail gpt-primary=0.25 &
OPENAI_BASE_URL=http://127.0.0.1:18081 ANTHROPIC_BASE_URL=http://127.0.0.1:18081 \
  FALLBACKS='{"gpt-primary":["gpt-backup"]}' BREAKER_THRESHOLD=5 \
  .venv/bin/python -m uvicorn llm_bridge.main:app --port 8080 &
.venv/bin/python scripts/create_key.py sk-demo me 600 5     # key, owner, requests/min, USD budget

curl -s localhost:8080/v1/chat/completions -H 'Authorization: Bearer sk-demo' -H 'content-type: application/json' \
  -d '{"model":"gpt-primary","messages":[{"role":"user","content":"hi"}]}' -i
curl -s 'localhost:8080/v1/usage/summary?since=2026-01-01' -H 'Authorization: Bearer sk-demo'
```

To point it at real providers, set `OPENAI_BASE_URL`, `OPENAI_API_KEY`, `ANTHROPIC_BASE_URL` and `ANTHROPIC_API_KEY`. That path has not been exercised.

### Configuration (environment, read by `llm_bridge/main.py`)

| Variable | Default | Meaning |
|---|---|---|
| `REDIS_URL`, `DATABASE_URL` | the docker compose services | Stores |
| `PG_POOL_SIZE` | 10 | Postgres connections per process |
| `FALLBACKS` | `{}` | JSON, `{"model": ["fallback", ...]}` |
| `MAX_ATTEMPTS` | 2 | Tries per request, primary included |
| `BACKOFF_BASE`, `BACKOFF_MAX` | 0.05, 2 | Seconds, see failover rules |
| `BREAKER_THRESHOLD`, `BREAKER_WINDOW`, `BREAKER_COOLDOWN` | 0 (off), 30, 30 | Circuit breaker |
| `CACHE_TTL` | 300 | Seconds. 0 turns the cache off |
| `COALESCE_MISSES` | 1 | Set to 0 to use independent cache fills |
| `FILL_LEASE_SECONDS` | 90 | Redis lease and maximum contention wait, in seconds |
| `UPSTREAM_TIMEOUT` | 30 | Seconds per upstream call |
| `ADMIN_KEY` | none | Bearer that may read every key's usage |

Calling `create_app(...)` directly takes the same settings as arguments, with the cache and breaker off unless set.

### Endpoints

| Endpoint | What it does |
|---|---|
| `POST /v1/chat/completions` | OpenAI chat. `claude*` models are translated to Anthropic and back. Streaming supported for every model. |
| `POST /v1/responses` | OpenAI Responses API on any provider. `previous_response_id` history is kept in Redis. Not streamed (400 if `stream` is set). |
| `POST /v1/messages` | Anthropic Messages. Claude models pass through unchanged, other models go through the OpenAI path. Not streamed (400). |
| `GET /v1/usage/summary` | Read-only. Per requested model: requests, tokens, cost, p50 and p95 latency, a latency histogram, cache hits and misses, fallback count. Query `since` (inclusive) and `until` (exclusive), ISO 8601 or a bare date (midnight UTC). A key sees its own rows, the admin key sees all. |

Responses carry `x-gateway-served-by`, `x-gateway-attempts` and `x-gateway-cache` (`hit`, `miss`, `coalesced`, `bypass` or `none`). `Cache-Control: no-cache` skips the cache for one request.

## Correctness evidence

```sh
python -m pytest -q                     # in-memory by default
scripts/with-services.sh               # disposable Redis and Postgres, full suite
scripts/with-services.sh python -m scripts.loadtest --out /tmp/gateway-results
```

Run these commands from the activated virtual environment. The helper creates
a unique Compose project on random loopback ports and removes its test volumes
on exit. The integration tests and load test reset their stores. Reserve
`REQUIRE_SERVICES=1` for disposable databases.

The usage summary distinguishes cold `cache_misses`, warm `cache_hits` and
`cache_coalesced`. The hit rate divides warm hits by all three outcomes.
Calls that bypass the cache stay outside the denominator.

A clean EOF alone cannot complete a stream. The gateway requires the
[OpenAI Chat](https://platform.openai.com/docs/api-reference/chat/create)
`[DONE]` marker or the [Anthropic Messages](https://platform.claude.com/docs/en/build-with-claude/streaming)
`message_stop` event. A malformed event or premature EOF before any output
can trigger fallback. After output starts, the gateway emits an error and
leaves the partial answer out of the cache.

Upstream faults come from a scripted fake transport (`Flaky` in `tests/conftest.py`: status codes, `Retry-After`, timeouts, connection errors, and a stream that dies after one good chunk), so every test is deterministic. Most tests run twice, on the in-memory store and on real Redis and Postgres.

| What is shown | Tests |
|---|---|
| Cold bursts, owner expiry, cancellation, failure recovery, cross-worker coordination and billing | `tests/test_fills.py` |
| Silent EOF, multiline SSE, missing terminal markers and provider errors | `tests/test_stream_completion.py` |
| Format translation both ways: system prompt hoisting, tool calls, parallel tool results merged into one Anthropic turn, streamed tool-call deltas | `tests/test_gateway.py` |
| Rate limit, budget cutoff, usage logging, Responses history, MCP OAuth agent loop | `tests/test_gateway.py` |
| Fallback on 500, 503, 429, timeout and connection failure; fallback to another provider is priced as the model that answered; the attempt budget is a hard bound; 4xx is not retried; all-failing returns the last error and logs nothing | `test_fallback_*`, `test_retry_budget_*`, `test_client_errors_*`, `test_all_upstreams_*` in `tests/test_features.py` |
| Cache: hit, miss, bypass, per-key isolation, different parameters are different entries, failures are not cached, TTL expiry, off by default | `test_cache_*` |
| Usage summary values, access rules, `since`/`until` boundaries (inclusive, exclusive, bad input gives 400), histogram buckets | `test_usage_summary_*` |
| Streaming switches provider only before the first byte; after it the error is surfaced, no second provider is called, nothing is logged or cached | `test_stream_*`, `test_cut_stream_*` |
| Streamed answers are cached for exact repeats and replayed identically; the usage chunk is added for accounting and hidden from clients that did not ask | `test_streamed_response_cached_*`, `test_stream_fallback_to_openai_*` |
| Backoff stays inside the exponential cap, honours `Retry-After`, is capped at `backoff_max`, ignores an unparseable header, never sleeps after the last try | `test_backoff_*`, `test_retry_after_*`, `test_no_sleep_*` |
| Breaker opens at the threshold, skips the model, ignores client errors, resets on success, forgets failures outside the window, half-open probe, all-open still tries the primary, applies to streams | `test_breaker_*` |
| `llm_bridge.main` run as a real uvicorn process with a fake upstream process, key creation script, fallback, cache hit, streaming and usage summary over HTTP | `tests/test_main.py` |
| An empty `OPENAI_API_KEY` sends no `Authorization` header (an empty bearer was an illegal header and surfaced as a 502; found by `test_main.py`) | `test_no_openai_key_*` |

## Load test

The following one-worker runs predate shared fills. The four-instance cold
burst above measures their effect separately.


`scripts/loadtest.py` starts a fake upstream process, a real `uvicorn llm_bridge.main:app` process (1 worker) and uses the docker compose Redis and Postgres. For each scenario it restarts the gateway, empties both stores, warms up, then sends 2,000 requests at concurrency 32 drawn round-robin from 200 distinct prompts. The upstream sleeps 50 ms per call and fails a fixed fraction of the primary model's calls (counter based, so counts are exact). Three runs per scenario. Raw data: [docs/loadtest/results.json](docs/loadtest/results.json), table: [docs/loadtest/results.md](docs/loadtest/results.md).

Median of three runs (host, versions and commit are in `meta` in the JSON):

| Scenario | Req/s (min-max) | p50 ms | p95 ms | p99 ms | Error rate | Upstream calls | Fallbacks | Cache hits |
|---|---|---|---|---|---|---|---|---|
| baseline (no fallback, no cache) | 269.8 (253.0-331.3) | 70.5 | 333.3 | 513.2 | 25.00% | 2000 | 0 | 0 |
| fallback | 110.4 (81.5-372.6) | 198.3 | 786.0 | 1305.8 | 0.00% | 2500 | 500 | 0 |
| cache | 312.6 (307.1-330.0) | 55.3 | 370.2 | 637.9 | 3.30% | 266 | 0 | 1734 |
| fallback + cache | 303.6 (293.3-313.7) | 56.3 | 365.1 | 611.9 | 0.00% | 250 | 50 | 1800 |
| stream, no fallback | 395.8 (393.0-417.4) | 65.3 | 161.5 | 326.3 | 25.00% | 2000 | 0 | 0 |
| stream, fallback | 337.9 (300.3-356.1) | 67.1 | 165.1 | 288.6 | 0.00% | 2500 | 500 | 0 |
| primary down, fallback | 177.7 (177.6-216.6) | 143.4 | 376.6 | 483.8 | 0.00% | 4000 | 2000 | 0 |
| primary down, fallback + breaker | 433.3 (323.3-437.7) | 61.0 | 158.2 | 300.5 | 0.00% | 2032 | 2000 | 0 |

How to read it:

- Error rate, upstream calls, fallback and cache counts are exact and repeat. Failover removes the 25% errors for 25% more upstream calls. The cache row still shows 3.30% errors because failures are never cached: the 66 misses that hit a failed primary call are errors, and a repeat of such a prompt is another miss that goes to the upstream again.
- Throughput and latency are not stable here. The machine ran other heavy jobs during the test (`loadavg_start` 37 on 14 cores in the JSON), and the fallback row ranges from 81.5 to 372.6 requests/s between its own three runs. Do not read the baseline versus fallback throughput gap as a cost of failover. The ordering that holds in every run is the breaker row against the no-breaker row under a total outage: all three runs are faster and make half the upstream calls.
- The upstream is a fake that sleeps. These numbers show the gateway and its stores under load, not provider latency.
- Streaming rows are faster than chat rows in this run partly because they ran later, when the host was less loaded. Compare within a pair, not across.

## Design boundaries

- Never run against a real Anthropic or OpenAI API. Error shapes, `Retry-After` formats (only the seconds form is read) and streaming events are those of the fakes and of the documented formats.
- Streaming works on `/v1/chat/completions` only. A stream that fails after its first chunk is not retried, not logged and not cached. Token usage for a Claude stream comes from `message_start` and `message_delta` events.
- The cache keys include the translated request, model and virtual key. JSON object field order is normalized. Array order and wording matter. Answers to non-zero-temperature requests are replayed as they were. Cache hits are logged with 0 tokens, so budgets are not charged.
- The breaker is per model, not per virtual key, and is checked before each request without a lock, so a burst can overshoot the threshold slightly.
- `Retry-After` can lengthen a sleep only up to `backoff_max`; a longer value is not waited out, the gateway moves to the next model after `backoff_max`.
- A model with no configured fallback is not retried on itself.
- Rate limiting is a fixed 60 second window in Redis, not sliding. The budget check reads the sum of the key's usage rows on every request, which grows with log size (no rollups).
- The price table in `store.py` is illustrative.
- Latency histogram and p50/p95 include cache hits.
- The burst uses four app instances inside one process. The original load test uses one worker. No TLS, no admin API for keys beyond `scripts/create_key.py`, no deployment setup.
- Responses and chat share cache entries for the same translated request.

## Repository map

```text
llm_bridge/fills.py      shared tasks and Redis lease coordination
llm_bridge/streaming.py  server-sent event parsing and completion checks
scripts/burst.py         four-instance cold cache experiment
scripts/with-services.sh disposable test databases
llm_bridge/app.py        endpoints, failover loop, backoff, streaming, cache use
llm_bridge/store.py      Redis (cache, rate limit, breaker, sessions) and Postgres (keys, usage log, summary SQL)
llm_bridge/translate.py  OpenAI <-> Anthropic <-> Responses conversion, stream translator
llm_bridge/mcp.py        MCP client (bearer and OAuth client credentials) and agent loop
llm_bridge/main.py       environment-configured uvicorn entry point
scripts/fake_upstream.py fake Anthropic + OpenAI server with latency and counted failures
scripts/loadtest.py      the load test above
scripts/create_key.py    create a virtual key
tests/                   conftest.py (scripted faults), memstore.py (in-memory store), test_*.py
docs/loadtest/           committed raw results and table
docker-compose.yml       Redis and Postgres for tests and the load test
```

## License

MIT
