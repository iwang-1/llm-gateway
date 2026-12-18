import asyncio, hmac, json, random, time, uuid
from datetime import datetime, timezone
import httpx
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from .store import Store, hash_key
from .fills import CacheFills, FillTimeout
from .streaming import chat_events, StreamFailure
from . import translate as T


class Upstream(Exception):
    def __init__(self, status, text, retry_after=None): self.status, self.text, self.retry_after = status, text, retry_after


def retry_after_s(v):
    """Retry-After in seconds. The HTTP-date form is ignored (treated as absent): providers send seconds."""
    try:
        return max(0.0, float(v))
    except (TypeError, ValueError):
        return None


def retryable(status): return status == 429 or status >= 500


def parse_ts(v: str | None):
    if not v:
        return None
    try:
        d = datetime.fromisoformat(v.replace("Z", "+00:00"))
    except ValueError:
        raise HTTPException(400, f"bad timestamp {v!r}; use ISO 8601, e.g. 2026-01-31 or 2026-01-31T12:00:00Z")
    return d if d.tzinfo else d.replace(tzinfo=timezone.utc)


async def read_body(req: Request, field="messages") -> dict:
    """Parse and check the part of a request body the gateway itself relies on; anything else is the provider's to judge."""
    try:
        b = await req.json()
    except ValueError:
        raise HTTPException(400, "body must be JSON") from None
    if not isinstance(b, dict):
        raise HTTPException(400, "body must be a JSON object")
    if not isinstance(b.get("model"), str) or not b["model"]:
        raise HTTPException(400, "model must be a non-empty string")
    v = b.get(field)
    if isinstance(v, str) and field == "input" and v:
        return b
    if not isinstance(v, list) or not v or not all(isinstance(m, dict) for m in v):
        raise HTTPException(400, f"{field} must be a non-empty list of objects")
    return b


def create_app(store: Store, anthropic_url: str, openai_url: str, anthropic_key="", openai_key="", http=None,
               fallbacks: dict | None = None, max_attempts=2, cache_ttl=0, upstream_timeout=30.0,
               admin_key="", backoff_base=0.05, backoff_max=2.0, breaker_threshold=0, breaker_window=30,
               breaker_cooldown=30, sleep=asyncio.sleep, rng=random.Random(),
               coalesce=True, fill_lease=90) -> FastAPI:
    """fallbacks: {model: [fallback models]}; max_attempts bounds tries per request (primary included).
    Between tries the gateway waits a full-jitter backoff (uniform up to backoff_base * 2^(try-1), capped at backoff_max),
    or the upstream's Retry-After if that is longer, never more than backoff_max.
    breaker_threshold > 0 turns on a per-model circuit breaker: that many retryable failures within breaker_window
    seconds skip the model for breaker_cooldown seconds. State lives in Redis, so workers share it.
    cache_ttl seconds; 0 (default) leaves the response cache off. admin_key (optional) may read every key's usage."""
    if fill_lease <= 0 or max_attempts < 1 or cache_ttl < 0:
        raise ValueError("fill_lease and max_attempts must be positive and cache_ttl nonnegative")
    app = FastAPI()
    fills = CacheFills(store, cache_ttl, fill_lease)
    http = http or httpx.AsyncClient(timeout=60)
    fallbacks = fallbacks or {}

    @app.on_event("startup")
    async def _s(): await store.start()

    @app.on_event("shutdown")
    async def _d():
        await fills.close()
        await store.close()
        await http.aclose()

    async def auth(authorization: str | None, limit=True):
        key = (authorization or "").removeprefix("Bearer ").strip()
        row = await store.lookup_key(key) if key else None
        if not row:
            raise HTTPException(401, "invalid key")
        if not limit:
            return key
        _, rpm, budget = row
        if not await store.allow(key, rpm):
            raise HTTPException(429, "rate limit exceeded")
        if await store.spent(key) >= float(budget):
            raise HTTPException(402, "budget exhausted")
        return key

    oai_headers = {"Authorization": f"Bearer {openai_key}"} if openai_key else {}  # an empty bearer is an illegal header

    def ok(r):
        if r.status_code >= 400:
            raise Upstream(r.status_code, r.text, retry_after_s(r.headers.get("retry-after")))
        try:
            j = r.json()
        except ValueError:
            j = None
        if not isinstance(j, dict):  # a 200 that is not a JSON object is a broken upstream, not a client error
            raise Upstream(502, "upstream returned a body that is not a JSON object")
        return j

    async def post_anthropic(body):
        return ok(await http.post(anthropic_url + "/v1/messages", json=body, timeout=upstream_timeout,
                                  headers={"x-api-key": anthropic_key, "anthropic-version": "2023-06-01"}))

    async def chat_call(req: dict, model: str):
        """One upstream attempt on `model` for an OpenAI-shaped request; returns (openai_json, provider, tokens_in, tokens_out)."""
        req = {**req, "model": model}
        try:
            if model.startswith("claude"):
                out, provider = T.anthropic_to_openai(await post_anthropic(T.openai_to_anthropic(req))), "anthropic"
            else:
                out, provider = ok(await http.post(openai_url + "/v1/chat/completions", json=req, timeout=upstream_timeout,
                                                   headers=oai_headers)), "openai"
            out["choices"][0]["message"]
            u = out.get("usage") or {}
        except (KeyError, IndexError, TypeError, AttributeError):
            raise Upstream(502, "upstream response is missing expected fields") from None
        return out, provider, u.get("prompt_tokens", 0), u.get("completion_tokens", 0)

    def delay(n, wait):
        d = rng.uniform(0, min(backoff_max, backoff_base * 2 ** (n - 1)))
        return max(d, min(wait, backoff_max)) if wait is not None else d

    async def failover(model: str, attempt):
        """Try model, then its fallbacks, at most max_attempts times. Returns (attempt result, model that answered, tries)."""
        cands = [model] + fallbacks.get(model, [])
        if breaker_threshold:  # skip models whose breaker is open; if all are open, try the primary so it can recover
            cands = [m for m in cands if not await store.breaker_open(m)] or cands[:1]
        cands, last = cands[:max_attempts], None
        for n, m in enumerate(cands, 1):
            wait = None
            try:
                res = await attempt(m)
                if breaker_threshold:
                    await store.breaker_ok(m)
                return res, m, n
            except Upstream as e:
                last, wait = HTTPException(e.status, e.text), e.retry_after
                if not retryable(e.status):
                    raise last  # a bad request would fail on the fallback too
            except httpx.TimeoutException:
                last = HTTPException(504, "upstream timeout")
            except httpx.TransportError:
                last = HTTPException(502, "upstream unreachable")
            if breaker_threshold:
                await store.breaker_fail(m, breaker_threshold, breaker_window, breaker_cooldown)
            if n < len(cands):
                await sleep(delay(n, wait))
        raise last

    async def serve(key: str, ns: str, req: dict, call, bypass=False, cacheable=True):
        """Share only equivalent non-streaming requests that can be cached."""
        t0, model = time.monotonic(), req["model"]
        cache = cacheable and cache_ttl and not bypass

        def elapsed():
            return int((time.monotonic() - t0) * 1000)

        async def load():
            (out, provider, pin, pout), served, attempts = await failover(model, call)
            await store.log_usage(key, model, provider, pin, pout, elapsed(),
                                  served_model=served, cache="miss" if cache else None)
            return {"out": out, "provider": provider, "served": served}, attempts

        if not cache:
            value, attempts = await load()
            status = "bypass" if bypass else None
        else:
            ck = "cache:" + hash_key(json.dumps([ns, hash_key(key), req], sort_keys=True))
            if coalesce:
                try:
                    value, attempts, status = await fills.run(ck, load)
                except FillTimeout:
                    raise HTTPException(504, "timed out waiting for cache fill") from None
            else:
                value = await store.cache_get(ck)
                if value is None:
                    value, attempts = await load()
                    await store.cache_set(ck, value, cache_ttl)
                    status = "miss"
                else:
                    status, attempts = "hit", 0
            if status != "miss":
                await store.log_usage(key, model, value["provider"], 0, 0, elapsed(),
                                      served_model=value["served"], cache=status)
        return value["out"], {"cache": status, "served": value["served"], "attempts": attempts}

    def hdrs(meta):
        return {"x-gateway-cache": meta["cache"] or "none", "x-gateway-served-by": meta["served"],
                "x-gateway-attempts": str(meta["attempts"])}

    def complete_meta(key: str, req: dict, bypass=False):
        """Route an OpenAI-shaped chat request to the provider by model prefix; always return OpenAI shape."""
        return serve(key, "chat", req, lambda m: chat_call(req, m), bypass, not req.get("stream"))

    async def complete(key: str, req: dict, bypass=False) -> dict:
        return (await complete_meta(key, req, bypass))[0]

    def no_cache(cc): return "no-cache" in (cc or "").lower()  # Cache-Control: no-cache skips the cache read and write

    @app.post("/v1/chat/completions")
    async def chat(req: Request, authorization: str | None = Header(None), cache_control: str | None = Header(None)):
        key = await auth(authorization)
        body = await read_body(req)
        if body.get("stream"):
            gen, meta = await serve_stream(key, body, no_cache(cache_control))
            return StreamingResponse(gen, media_type="text/event-stream", headers=hdrs(meta))
        out, meta = await complete_meta(key, body, no_cache(cache_control))
        return JSONResponse(out, headers=hdrs(meta))

    async def upstream_stream(req, m, usage):
        """Async generator of OpenAI-shaped SSE strings from model m. Raises Upstream/httpx errors on the first
        __anext__ if the upstream fails before sending anything. `usage` is filled in as token counts arrive."""
        req = {**req, "model": m}
        want = (req.get("stream_options") or {}).get("include_usage")
        if m.startswith("claude"):
            body = {**T.openai_to_anthropic(req), "stream": True}
            cm = http.stream("POST", anthropic_url + "/v1/messages", json=body, timeout=upstream_timeout,
                             headers={"x-api-key": anthropic_key, "anthropic-version": "2023-06-01"})
        else:
            body = {**req, "stream_options": {"include_usage": True}}
            cm = http.stream("POST", openai_url + "/v1/chat/completions", json=body, timeout=upstream_timeout,
                             headers=oai_headers)
        async with cm as r:
            if r.status_code >= 400:
                await r.aread()
                raise Upstream(r.status_code, r.text, retry_after_s(r.headers.get("retry-after")))
            async for chunk in chat_events(r.aiter_lines(), anthropic=m.startswith("claude"),
                                           include_usage=want, usage=usage):
                yield chunk

    async def serve_stream(key: str, req: dict, bypass=False):
        """Streams: cache replay, else failover until some provider sends a first chunk, then pass chunks through.
        After the first chunk the provider is fixed; a later failure ends the stream with an error event."""
        t0, model = time.time(), req["model"]
        ck = None
        if cache_ttl and not bypass:
            ck = "cache:" + hash_key(json.dumps([hash_key(key), req], sort_keys=True))
            hit = await store.cache_get(ck)
            if hit:
                await store.log_usage(key, model, hit["provider"], 0, 0, int((time.time() - t0) * 1000),
                                      served_model=hit["served"], cache="hit")

                async def replay():
                    for c in hit["chunks"]:
                        yield c
                return replay(), {"cache": "hit", "served": hit["served"], "attempts": 0}

        async def attempt(m):
            usage = {}
            gen = upstream_stream(req, m, usage)
            try:
                first = await gen.__anext__()
            except (StreamFailure, StopAsyncIteration) as exc:
                raise Upstream(502, "invalid or incomplete upstream stream") from exc
            return gen, first, usage
        (gen, first, usage), m, attempts = await failover(model, attempt)
        provider = "anthropic" if m.startswith("claude") else "openai"

        async def body():
            chunks = [first] if ck else None
            try:
                yield first
                async for c in gen:
                    if chunks is not None:
                        chunks.append(c)
                    yield c
            except (httpx.HTTPError, httpx.StreamError, StreamFailure) as e:
                if breaker_threshold:
                    await store.breaker_fail(m, breaker_threshold, breaker_window, breaker_cooldown)
                msg = {"error": {"type": "upstream_error", "message": f"upstream stream failed after the first chunk: {type(e).__name__}"}}
                yield "data: " + json.dumps(msg) + "\n\n"  # no [DONE]: the client can tell the stream is incomplete
                return
            finally:
                await gen.aclose()
            await store.log_usage(key, model, provider, usage.get("in", 0), usage.get("out", 0),
                                  int((time.time() - t0) * 1000), served_model=m, cache="miss" if ck else None)
            if ck:
                await store.cache_set(ck, {"chunks": chunks, "provider": provider, "served": m}, cache_ttl)
        return body(), {"cache": "miss" if ck else ("bypass" if bypass else None), "served": m, "attempts": attempts}

    @app.post("/v1/messages")
    async def messages(req: Request, authorization: str | None = Header(None), x_api_key: str | None = Header(None),
                       cache_control: str | None = Header(None)):
        """Anthropic-shaped front door: accept Messages requests, serve any provider."""
        key = await auth(authorization or ("Bearer " + (x_api_key or "")))
        a = await read_body(req)
        if a.get("stream"):
            raise HTTPException(400, "streaming is only supported on /v1/chat/completions")
        oa = {"model": a["model"], "max_tokens": a.get("max_tokens"), "messages":
              ([{"role": "system", "content": a["system"]}] if a.get("system") else []) + a["messages"]}

        async def call(m):
            if m.startswith("claude"):  # native passthrough keeps everything Anthropic-specific
                j = await post_anthropic({**a, "model": m})
                if not isinstance(j.get("content"), list):
                    raise Upstream(502, "upstream response is missing expected fields")
                u = j.get("usage") or {}
                return j, "anthropic", u.get("input_tokens", 0), u.get("output_tokens", 0)
            out, provider, pin, pout = await chat_call(oa, m)
            c = out["choices"][0]["message"]["content"] or ""
            return ({"id": out.get("id", "msg_" + uuid.uuid4().hex), "type": "message", "role": "assistant", "model": a["model"],
                     "content": [{"type": "text", "text": c}], "stop_reason": "end_turn",
                     "usage": {"input_tokens": pin, "output_tokens": pout}}, provider, pin, pout)
        out, meta = await serve(key, "messages", a, call, no_cache(cache_control), not a.get("stream"))
        return JSONResponse(out, headers=hdrs(meta))

    @app.post("/v1/responses")
    async def responses(req: Request, authorization: str | None = Header(None), cache_control: str | None = Header(None)):
        """Responses API on any provider: previous_response_id history lives in Redis for non-OpenAI backends."""
        key = await auth(authorization)
        b = await read_body(req, "input")
        if b.get("stream"):
            raise HTTPException(400, "streaming is only supported on /v1/chat/completions")
        history = []
        if b.get("previous_response_id"):
            history = await store.load_session(b["previous_response_id"])
            if history is None:
                raise HTTPException(404, "unknown previous_response_id")
        msgs = history + T.responses_input_to_messages(b["input"], None if history else b.get("instructions"))
        creq = {"model": b["model"], "messages": msgs, "max_tokens": b.get("max_output_tokens")}
        if b.get("tools"):
            creq["tools"] = [{"type": "function", "function": {k: t[k] for k in ("name", "description", "parameters") if k in t}}
                             for t in b["tools"] if t.get("type") == "function"]
        out, meta = await complete_meta(key, creq, no_cache(cache_control))
        m = out["choices"][0]["message"]
        rid = "resp_" + uuid.uuid4().hex
        await store.save_session(rid, msgs + [m])
        output = []
        if m.get("content"):
            output.append({"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": m["content"]}]})
        for tc in m.get("tool_calls", []):
            output.append({"type": "function_call", "call_id": tc["id"], "name": tc["function"]["name"],
                           "arguments": tc["function"]["arguments"]})
        return JSONResponse({"id": rid, "object": "response", "model": b["model"], "output": output,
                "output_text": m.get("content") or "", "previous_response_id": b.get("previous_response_id"),
                "usage": {"input_tokens": out["usage"]["prompt_tokens"], "output_tokens": out["usage"]["completion_tokens"]}},
                headers=hdrs(meta))

    @app.get("/v1/usage/summary")
    async def usage_summary(authorization: str | None = Header(None), since: str | None = None, until: str | None = None):
        """Read-only. A virtual key sees its own usage per model; admin_key sees every key.
        since (inclusive) and until (exclusive) are ISO 8601 timestamps; a bare date means midnight UTC."""
        t = (parse_ts(since), parse_ts(until))
        bearer = (authorization or "").removeprefix("Bearer ").strip()
        if admin_key and hmac.compare_digest(bearer, admin_key):
            return {"rows": await store.usage_summary(None, *t)}
        return {"rows": await store.usage_summary(await auth(authorization, limit=False), *t)}

    app.state.complete = complete
    return app
