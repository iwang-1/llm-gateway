# llm-gateway

A small LLM gateway in FastAPI. It exposes OpenAI `/v1/chat/completions`, OpenAI `/v1/responses` and Anthropic `/v1/messages`, and routes by model name to an Anthropic or OpenAI-compatible upstream.

- **Translation:** system-prompt hoisting, tool/function calling both ways, parallel tool results merged into one Anthropic user turn, streamed `input_json_delta` -> OpenAI tool-call deltas.
- **Responses API on any provider:** `previous_response_id` history is kept in Redis (1h TTL), so non-OpenAI models get stateful conversations.
- **Virtual keys:** hashed in Postgres with per-key RPM (Redis fixed window, atomic INCR+EXPIRE) and USD budget; every call is logged to `usage_log` with tokens, cost and latency.
- **MCP client + agent loop:** JSON-RPC tool listing/calls with bearer or OAuth client-credentials auth (early refresh, one retry on 401); tool errors are returned to the model instead of aborting the loop.

## Run the tests
```
docker compose up -d        # postgres :55432, redis :56379
python -m venv .venv && .venv/bin/pip install fastapi uvicorn httpx "redis>=5" "psycopg[binary]" pytest pytest-asyncio
.venv/bin/pytest
```

## Scope and limits
Tests run against in-process mock providers and a mock MCP server; it has not been run against live Anthropic/OpenAI APIs. Responses streaming, non-function built-in tools, and image inputs are not implemented. Price table is illustrative. Rate limiting is a fixed window, not a sliding one. Single-process, no deployment.
