import json, os, time, uuid
import httpx
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from .store import Store
from . import translate as T


def create_app(store: Store, anthropic_url: str, openai_url: str, anthropic_key="", openai_key="", http=None) -> FastAPI:
    app = FastAPI()
    http = http or httpx.AsyncClient(timeout=60)

    @app.on_event("startup")
    async def _s(): await store.start()

    @app.on_event("shutdown")
    async def _d(): await store.close(); await http.aclose()

    async def auth(authorization: str | None):
        key = (authorization or "").removeprefix("Bearer ").strip()
        row = await store.lookup_key(key) if key else None
        if not row:
            raise HTTPException(401, "invalid key")
        _, rpm, budget = row
        if not await store.allow(key, rpm):
            raise HTTPException(429, "rate limit exceeded")
        if await store.spent(key) >= float(budget):
            raise HTTPException(402, "budget exhausted")
        return key

    async def complete(key: str, req: dict) -> dict:
        """Route an OpenAI-shaped chat request to the provider by model prefix; always return OpenAI shape."""
        t0, model = time.time(), req["model"]
        if model.startswith("claude"):
            r = await http.post(anthropic_url + "/v1/messages", json=T.openai_to_anthropic(req),
                                headers={"x-api-key": anthropic_key, "anthropic-version": "2023-06-01"})
            provider = "anthropic"
            if r.status_code >= 400:
                raise HTTPException(r.status_code, r.text)
            out = T.anthropic_to_openai(r.json())
        else:
            r = await http.post(openai_url + "/v1/chat/completions", json=req,
                                headers={"Authorization": f"Bearer {openai_key}"})
            provider = "openai"
            if r.status_code >= 400:
                raise HTTPException(r.status_code, r.text)
            out = r.json()
        u = out.get("usage", {})
        await store.log_usage(key, model, provider, u.get("prompt_tokens", 0), u.get("completion_tokens", 0),
                              int((time.time() - t0) * 1000))
        return out

    @app.post("/v1/chat/completions")
    async def chat(req: Request, authorization: str | None = Header(None)):
        key = await auth(authorization)
        body = await req.json()
        if body.get("stream") and body["model"].startswith("claude"):
            return await _stream_anthropic(key, body)
        return JSONResponse(await complete(key, body))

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
    async def messages(req: Request, authorization: str | None = Header(None), x_api_key: str | None = Header(None)):
        """Anthropic-shaped front door: accept Messages requests, serve any provider."""
        key = await auth(authorization or ("Bearer " + (x_api_key or "")))
        a = await req.json()
        oa = {"model": a["model"], "max_tokens": a.get("max_tokens"), "messages":
              ([{"role": "system", "content": a["system"]}] if a.get("system") else []) + a["messages"]}
        if a["model"].startswith("claude"):
            r = await http.post(anthropic_url + "/v1/messages", json=a,
                                headers={"x-api-key": anthropic_key, "anthropic-version": "2023-06-01"})
            u = r.json().get("usage", {})
            await store.log_usage(key, a["model"], "anthropic", u.get("input_tokens", 0), u.get("output_tokens", 0), 0)
            return JSONResponse(r.json(), status_code=r.status_code)
        out = await complete(key, oa)
        m = out["choices"][0]["message"]
        return {"id": out.get("id", "msg_" + uuid.uuid4().hex), "type": "message", "role": "assistant", "model": a["model"],
                "content": [{"type": "text", "text": m["content"] or ""}], "stop_reason": "end_turn",
                "usage": {"input_tokens": out["usage"]["prompt_tokens"], "output_tokens": out["usage"]["completion_tokens"]}}

    @app.post("/v1/responses")
    async def responses(req: Request, authorization: str | None = Header(None)):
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
        out = await complete(key, creq)
        m = out["choices"][0]["message"]
        rid = "resp_" + uuid.uuid4().hex
        await store.save_session(rid, msgs + [m])
        output = []
        if m.get("content"):
            output.append({"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": m["content"]}]})
        for tc in m.get("tool_calls", []):
            output.append({"type": "function_call", "call_id": tc["id"], "name": tc["function"]["name"],
                           "arguments": tc["function"]["arguments"]})
        return {"id": rid, "object": "response", "model": b["model"], "output": output,
                "output_text": m.get("content") or "", "previous_response_id": b.get("previous_response_id"),
                "usage": {"input_tokens": out["usage"]["prompt_tokens"], "output_tokens": out["usage"]["completion_tokens"]}}

    app.state.complete = complete
    return app
