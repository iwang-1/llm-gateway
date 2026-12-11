import hmac, json, time, uuid
import httpx
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from .store import Store, hash_key
from . import translate as T


class Upstream(Exception):
    def __init__(self, status, text): self.status, self.text = status, text


def create_app(store: Store, anthropic_url: str, openai_url: str, anthropic_key="", openai_key="", http=None,
               fallbacks: dict | None = None, max_attempts=2, cache_ttl=0, upstream_timeout=30.0,
               admin_key="") -> FastAPI:
    """fallbacks: {model: [fallback models]}; max_attempts bounds tries per request (primary included).
    cache_ttl seconds; 0 (default) leaves the response cache off. admin_key (optional) may read every key's usage."""
    app = FastAPI()
    http = http or httpx.AsyncClient(timeout=60)
    fallbacks = fallbacks or {}

    @app.on_event("startup")
    async def _s(): await store.start()

    @app.on_event("shutdown")
    async def _d(): await store.close(); await http.aclose()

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

    def ok(r):
        if r.status_code >= 400:
            raise Upstream(r.status_code, r.text)
        return r.json()

    async def post_anthropic(body):
        return ok(await http.post(anthropic_url + "/v1/messages", json=body, timeout=upstream_timeout,
                                  headers={"x-api-key": anthropic_key, "anthropic-version": "2023-06-01"}))

    async def chat_call(req: dict, model: str):
        """One upstream attempt on `model` for an OpenAI-shaped request; returns (openai_json, provider, tokens_in, tokens_out)."""
        req = {**req, "model": model}
        if model.startswith("claude"):
            out, provider = T.anthropic_to_openai(await post_anthropic(T.openai_to_anthropic(req))), "anthropic"
        else:
            out, provider = ok(await http.post(openai_url + "/v1/chat/completions", json=req, timeout=upstream_timeout,
                                               headers={"Authorization": f"Bearer {openai_key}"})), "openai"
        u = out.get("usage", {})
        return out, provider, u.get("prompt_tokens", 0), u.get("completion_tokens", 0)

    async def serve(key: str, ns: str, req: dict, call, bypass=False, cacheable=True):
        """Cache lookup -> primary then fallbacks (bounded by max_attempts) -> usage log. Returns (json, meta)."""
        t0, model = time.time(), req["model"]
        ck = None
        if cacheable and cache_ttl and not bypass:
            ck = "cache:" + hash_key(json.dumps([ns, hash_key(key), req], sort_keys=True))
            hit = await store.cache_get(ck)
            if hit:
                await store.log_usage(key, model, hit["provider"], 0, 0, int((time.time() - t0) * 1000),
                                      served_model=hit["served"], cache="hit")
                return hit["out"], {"cache": "hit", "served": hit["served"], "attempts": 0}
        last = None
        for attempts, m in enumerate(([model] + fallbacks.get(model, []))[:max_attempts], 1):
            try:
                out, provider, pin, pout = await call(m)
                break
            except Upstream as e:
                last = HTTPException(e.status, e.text)
                if not (e.status == 429 or e.status >= 500):
                    raise last  # a bad request would fail on the fallback too
            except httpx.TimeoutException:
                last = HTTPException(504, "upstream timeout")
            except httpx.TransportError:
                last = HTTPException(502, "upstream unreachable")
        else:
            raise last
        cache = "miss" if ck else ("bypass" if bypass else None)
        await store.log_usage(key, model, provider, pin, pout, int((time.time() - t0) * 1000), served_model=m,
                              cache="miss" if ck else None)
        if ck:
            await store.cache_set(ck, {"out": out, "provider": provider, "served": m}, cache_ttl)
        return out, {"cache": cache, "served": m, "attempts": attempts}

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
        body = await req.json()
        if body.get("stream") and body["model"].startswith("claude"):
            return await _stream_anthropic(key, body)  # streams are not cached and cannot fall back once bytes are sent
        out, meta = await complete_meta(key, body, no_cache(cache_control))
        return JSONResponse(out, headers=hdrs(meta))

    async def _stream_anthropic(key, body):
        a = T.openai_to_anthropic(body); a["stream"] = True

        async def gen():
            async with http.stream("POST", anthropic_url + "/v1/messages", json=a,
                                   headers={"x-api-key": anthropic_key, "anthropic-version": "2023-06-01"}) as r:
                tr = T.StreamTranslator()
                async for line in r.aiter_lines():
                    if line.startswith("data: "):
                        out = tr.feed(json.loads(line[6:]))
                        if out:
                            yield out
                yield "data: [DONE]\n\n"
        return StreamingResponse(gen(), media_type="text/event-stream")

    @app.post("/v1/messages")
    async def messages(req: Request, authorization: str | None = Header(None), x_api_key: str | None = Header(None),
                       cache_control: str | None = Header(None)):
        """Anthropic-shaped front door: accept Messages requests, serve any provider."""
        key = await auth(authorization or ("Bearer " + (x_api_key or "")))
        a = await req.json()
        oa = {"model": a["model"], "max_tokens": a.get("max_tokens"), "messages":
              ([{"role": "system", "content": a["system"]}] if a.get("system") else []) + a["messages"]}

        async def call(m):
            if m.startswith("claude"):  # native passthrough keeps everything Anthropic-specific
                j = await post_anthropic({**a, "model": m})
                u = j.get("usage", {})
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
        b = await req.json()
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
    async def usage_summary(authorization: str | None = Header(None)):
        """Read-only. A virtual key sees its own usage per model; admin_key sees every key."""
        bearer = (authorization or "").removeprefix("Bearer ").strip()
        if admin_key and hmac.compare_digest(bearer, admin_key):
            return {"rows": await store.usage_summary()}
        return {"rows": await store.usage_summary(await auth(authorization, limit=False))}

    app.state.complete = complete
    return app
