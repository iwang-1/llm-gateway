# llm-gateway

[![CI](https://github.com/iwang-1/llm-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/iwang-1/llm-gateway/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

A small LLM gateway in FastAPI. One virtual key works with OpenAI Chat, OpenAI
Responses and Anthropic Messages clients. The gateway picks the upstream by
model name, fails over when it breaks, caches exact repeats and records tokens,
cost and latency in Postgres.

It has only run against fake upstreams, with no provider keys. It is a systems
project with test and load-test evidence, not a production gateway.

![Timeline of 14 requests. The primary fails three times, the circuit breaker skips it for four requests while the backup answers, then the primary takes traffic again.](docs/failover.svg)

A recorded run on real Redis and Postgres
([data](docs/failover.json), [recorder](scripts/record_failover.py),
[drawing script](scripts/figures.py)). A test replays it on the in-memory store
and fails if the sequence changes.

## Results at a glance

- **Failover:** with the primary failing 25% of calls, client errors went from
  **25.00% to 0.00%** over 2,000 requests, for 500 extra upstream calls.
- **Circuit breaker:** with the primary fully down, upstream calls fell from
  **4,000 to 2,032** for 2,000 requests. Median throughput went from 167.1 to
  349.2 requests/s.
- **Cache:** 200 distinct prompts over 2,000 requests gave **1,800 hits** and
  250 upstream calls.
- **Cold burst:** 32 identical requests across four app instances cost **1 call**
  to each model with shared cache fill, against 32 without it.
- **Tests:** 189 pass, including the Redis 7 and Postgres 16 variants. CI sets
  `REQUIRE_SERVICES=1`, so those cannot silently skip.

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

| Part | Holds |
|---|---|
| Redis | response cache, rate limit counters, breaker state, fill leases, Responses history (1 hour) |
| Postgres | hashed virtual keys and `usage_log`: requested and served model, tokens, cost, latency, cache outcome |

### Failover rules

1. Candidates are the requested model followed by its configured fallbacks. Models whose breaker is open are skipped. If all are open, the requested model is tried anyway so it can recover.
2. At most `max_attempts` models are tried (default 2, primary included).
3. Timeouts, connection errors, 429 and 5xx move on to the next candidate. Other 4xx responses are returned at once, because the next model would reject them too.
4. Between tries the gateway sleeps a full-jitter backoff (uniform between 0 and `backoff_base * 2^(try-1)`, capped at `backoff_max`). If the upstream sent a numeric `Retry-After` that is longer, it sleeps that long instead, never more than `backoff_max`. It does not sleep after the last try.
5. Streams use the same loop until the first chunk arrives. After that the provider is fixed.

### Circuit breaker

The breaker is per model, with state in Redis so all workers share it. It is off by default.

- `breaker_threshold` retryable failures within `breaker_window` seconds open it for `breaker_cooldown` seconds.
- After the cooldown, one more failure re-opens it and a success clears the count.
- 4xx responses other than 429 are not counted.

### When Redis or Postgres fail

| Dependency | What the gateway does |
|---|---|
| Redis (down, or silent past `redis_timeout`, default 1 s) | Cache, breaker and rate limit switch off for that request. The call still reaches the provider, is billed once, and answers `x-gateway-cache: bypass`. Responses history is not saved, so a later `previous_response_id` gets 503. |
| Postgres, key lookup or usage summary | 503. Nothing can be authorized, so no provider is called. |
| Postgres, usage write after a provider call | The response is returned. The lost row is logged and counted in `gateway_dependency_errors_total{kind="usage_log"}`. |

The rate limiter fails open: while Redis is down there is no requests-per-minute
limit. Budgets live in Postgres and still apply.

### Stream completion

A stream is complete only when the provider sends its end marker: `[DONE]` for
[OpenAI Chat](https://platform.openai.com/docs/api-reference/chat/create),
`message_stop` for [Anthropic](https://platform.claude.com/docs/en/build-with-claude/streaming).

- A malformed event or early EOF before any output can trigger fallback.
- After output starts, the gateway sends an `upstream_error` event and no `[DONE]`.
- An incomplete stream is neither logged as a finished call nor cached.

### Shared cache fill

Identical cold requests share one upstream call. This applies to cacheable,
non-streaming requests with the same virtual key and endpoint.

1. Every caller passes its own key, rate and budget checks.
2. One worker takes an expiring Redis lease and runs the failover loop. Other
   callers wait, and cancelling one leaves the call running.
3. Usage is charged once. Waiters log zero tokens and get
   `x-gateway-cache: coalesced`.
4. The answer is published only if the worker still owns the lease.

A crashed worker's lease expires. A very slow call can outlive its lease, so a
second call may start. Failed fills are not cached, and a waiter that reaches its
deadline gets HTTP 504.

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

To point it at real providers instead, set `OPENAI_BASE_URL`, `OPENAI_API_KEY`, `ANTHROPIC_BASE_URL` and `ANTHROPIC_API_KEY`. That path has not been exercised.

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
| `MAX_UPSTREAM_CONNECTIONS` | 200 | Connections to providers per process |

Calling `create_app(...)` directly takes the same settings as arguments, with the cache and breaker off unless set.

### Endpoints

| Endpoint | What it does |
|---|---|
| `POST /v1/chat/completions` | OpenAI chat. `claude*` models are translated to Anthropic and back. Streaming supported for every model. |
| `POST /v1/responses` | OpenAI Responses API on any provider. `previous_response_id` history is kept in Redis. Not streamed (400 if `stream` is set). |
| `POST /v1/messages` | Anthropic Messages. Claude models pass through unchanged, other models go through the OpenAI path. Not streamed (400). |
| `GET /v1/usage/summary` | Read-only. Per requested model: requests, tokens, cost, p50 and p95 latency, a latency histogram, cache hits, misses and coalesced, fallback count. Query `since` (inclusive) and `until` (exclusive), ISO 8601 or a bare date (midnight UTC). A key sees its own rows, the admin key sees all. |

Send the virtual key as `Authorization: Bearer <key>`; `/v1/messages` also
accepts `x-api-key`, as Anthropic clients send it. An unknown key gets 401, a key
over its requests per minute 429, and a spent budget 402.

Operations: `GET /healthz` returns Postgres and Redis reachability (503 only when
Postgres is down). `GET /metrics` returns Prometheus text for this process:
request counts and durations per endpoint and status, upstream attempts per
model, cache outcomes, fallback responses, absorbed dependency errors and, when
the breaker is on, `gateway_breaker_open` per model. With `ADMIN_KEY` set, the
metrics bearer must match it.

Responses carry `x-gateway-served-by`, `x-gateway-attempts` and `x-gateway-cache` (`hit`, `miss`, `coalesced`, `bypass` or `none`). `Cache-Control: no-cache` skips the cache for one request.

`llm_bridge/mcp.py` is a library, not an endpoint: an MCP client (bearer or OAuth
client credentials) and a tool-calling loop that can run on `app.state.complete`.

## Tracing, dashboard and console

Set `OTEL_EXPORTER_OTLP_ENDPOINT` and every request is traced with OpenTelemetry, one `upstream.attempt` span per
try, so a failover shows up as two spans. Span attributes hold model names and attempt numbers, not prompts, keys or
provider error text. Set `ACTIVEMQ_HOST` and each usage row is also published to an ActiveMQ queue; `console/consumer.py`
stores the events in MongoDB, indexes them in Elasticsearch and `console/api.py` serves a small Vue page over both.
A broker outage drops events and never slows a request.

```bash
docker compose -f docker-compose.yml -f docker-compose.observability.yml up -d
pip install -r requirements.txt -r console/requirements.txt
(cd console/web && npm ci && npm run build)
python scripts/e2e_console.py    # fake upstream; checks MongoDB, Elasticsearch, Tempo, Prometheus and Grafana
```

Grafana is on port 3000 (dashboard "LLM Gateway"). The console has no login: keep it on localhost.

## Deploy

- `Dockerfile` and `deploy/helm/llm-gateway`: Kubernetes, with Redis, Postgres and a Secret supplied by you.
- `deploy/ansible/playbook.yml`: a single Ubuntu host, run by systemd as an unprivileged user.
- `Jenkinsfile`: install, test, lint the chart.

The chart was installed on a local kind cluster and the playbook run twice (second run changed nothing) in a systemd
container. Neither has run in production.

## Correctness evidence

```sh
python -m pytest -q          # in-memory only
scripts/with-services.sh     # disposable Redis and Postgres, full suite
```

Run both from the activated virtual environment. The helper uses its own Compose
project on random ports and removes it on exit. The integration tests reset their
stores, so set `REQUIRE_SERVICES=1` only for disposable databases.

Upstream faults are scripted (`Flaky` in [tests/conftest.py](tests/conftest.py)):
status codes, `Retry-After`, timeouts, connection errors and a stream cut after
one chunk.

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
| Malformed bodies (bad JSON, missing `model`, empty or wrong-typed `messages`/`input`) get 400 and never reach a provider. A provider's 200 that is not JSON or lacks `choices` is a retryable 502 | `tests/test_hardening.py` |
| Redis down or hung: requests are served once, billed once, failover still works, the limiter fails open, features resume when Redis returns. Postgres down gives 503, and a failed usage write keeps the response | `tests/test_outages.py` |
| `/metrics` counts match what happened, including the breaker gauge and admin-key protection | `tests/test_metrics.py` |
| An empty `OPENAI_API_KEY` sends no `Authorization` header (an empty bearer was an illegal header and surfaced as a 502; found by `test_main.py`) | `test_no_openai_key_*` |

## Benchmarks

### Load test

![Bar chart of client error rate and upstream calls for the eight load test scenarios.](docs/loadtest/results.svg)

[scripts/loadtest.py](scripts/loadtest.py) runs one `uvicorn` worker against
Redis, Postgres and a fake upstream that sleeps 50 ms per call. Each run sends
2,000 requests at concurrency 32, drawn from 200 prompts. Rows are medians of
three runs. See the [raw data](docs/loadtest/results.json) and
[table](docs/loadtest/results.md).

| Scenario | Req/s (min-max) | p50 ms | p95 ms | p99 ms | Error rate | Upstream calls | Fallbacks | Cache hits |
|---|---|---|---|---|---|---|---|---|
| baseline (no fallback, no cache) | 299.6 (229.8-305.5) | 81.5 | 223.3 | 445.8 | 25.00% | 2000 | 0 | 0 |
| fallback | 163.0 (161.0-391.4) | 147.3 | 518.3 | 765.5 | 0.00% | 2500 | 500 | 0 |
| cache | 278.4 (273.8-303.6) | 63.9 | 385.3 | 708.4 | 3.30% | 266 | 0 | 1734 |
| fallback + cache | 286.6 (264.9-308.2) | 56.5 | 410.8 | 697.5 | 0.00% | 250 | 50 | 1800 |
| stream, no fallback | 362.6 (342.1-394.7) | 82.6 | 116.2 | 271.6 | 25.00% | 2000 | 0 | 0 |
| stream, fallback | 270.0 (254.8-321.9) | 95.5 | 203.1 | 325.2 | 0.00% | 2500 | 500 | 0 |
| primary down, fallback | 167.1 (165.1-188.8) | 151.1 | 445.8 | 670.7 | 0.00% | 4000 | 2000 | 0 |
| primary down, fallback + breaker | 349.2 (333.7-352.5) | 75.2 | 166.3 | 401.7 | 0.00% | 2032 | 2000 | 0 |

- Error rates and call, fallback and hit counts are exact and repeat.
- The cache-only row keeps 3.30% errors: 66 misses hit a failing primary call,
  and failures are never cached.
- Throughput and latency vary with the laptop. The fallback row ranges from
  161.0 to 391.4 requests/s across its own runs, so do not read baseline against
  fallback as a cost or a gain.
- The breaker comparison holds in every run: the slowest run with it beat the
  fastest without it.

Reproduce it and redraw the chart:

```bash
scripts/with-services.sh python scripts/loadtest.py
```

```bash
python -m scripts.figures
```

### Cold burst

Four app instances share Redis and Postgres. The primary always returns 503, the
backup answers after a delay, and 32 identical requests arrive with a cold cache.

| 32 simultaneous requests | Ordinary cache | Shared cache fill |
|---|---:|---:|
| Failed primary calls | 32 | 1 |
| Successful backup calls | 32 | 1 |
| Successful client responses | 32 | 32 |
| Usage rows written | 32 | 32 |
| Simulated tokens counted | 4,800 | 150 |

All [three paired runs](docs/loadtest/burst.json) gave these counts
([script](scripts/burst.py)). HTTP is in process, so this measures calls avoided,
not latency.

```bash
scripts/with-services.sh python -m scripts.burst
```

## Design boundaries

- Never run against a real Anthropic or OpenAI API. Error shapes, `Retry-After` formats (only the seconds form is read) and streaming events are those of the fakes and of the documented formats.
- Streaming works on `/v1/chat/completions` only. A stream that fails after its first chunk is not retried, not logged and not cached. Token usage for a Claude stream comes from `message_start` and `message_delta` events.
- Translation is partial. Toward Claude, only text content, tools, `temperature` and `max_tokens` (default 1024) are carried over. `/v1/messages` to a non-Claude model forwards `system`, `messages` and `max_tokens` and returns text only. `/v1/responses` uses `input`, `instructions` (first turn only), `max_output_tokens` and function tools.
- The cache keys include the translated request, model and virtual key. JSON object field order is normalized. Array order and wording matter. Answers to non-zero-temperature requests are replayed as they were. Cache hits are logged with 0 tokens, so budgets are not charged.
- The breaker is per model, not per virtual key, and is checked before each request without a lock, so a burst can overshoot the threshold slightly.
- `Retry-After` can lengthen a sleep only up to `backoff_max`; a longer value is not waited out, the gateway moves to the next model after `backoff_max`.
- A model with no configured fallback is not retried on itself.
- Rate limiting is a fixed 60 second window in Redis, not sliding, and fails open when Redis is down. The budget check reads the sum of the key's usage rows on every request, which grows with log size (no rollups).
- Metrics are per process and in memory, so run a scrape per worker. There is no dashboard.
- The budget check and the usage write are separate steps, so concurrent requests can overshoot a budget by the cost of the requests in flight.
- The price table in `store.py` is illustrative.
- Latency histogram and p50/p95 include cache hits.
- The load test uses one worker and the burst runs four app instances in one process. No TLS, no admin API for keys beyond `scripts/create_key.py`, no deployment setup.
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
scripts/record_failover.py records the run in the first picture
scripts/figures.py       draws both figures from committed data
scripts/create_key.py    create a virtual key
tests/                   conftest.py (scripted faults), memstore.py (in-memory store), test_*.py
docs/                    recorded run, load test results, figures
docker-compose.yml       Redis and Postgres for tests and the load test
```

## License

MIT
