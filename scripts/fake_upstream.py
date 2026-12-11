"""A fake Anthropic + OpenAI upstream for load tests and demos. No network, no keys.
python scripts/fake_upstream.py --port 18081 --latency-ms 50 --fail gpt-primary=0.25
A model listed in --fail fails with 503 on exactly that fraction of its calls (counter based, so the count is exact
and repeatable). GET /_stats returns calls per model; POST /_reset zeroes them."""
import argparse, asyncio, json
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse


def make_app(latency_ms=50, fail=None, retry_after=None):
    app, fail, calls = FastAPI(), fail or {}, {}

    async def admit(model):
        n = calls[model] = calls.get(model, 0) + 1
        await asyncio.sleep(latency_ms / 1000)
        r = fail.get(model, 0)
        if int(n * r) != int((n - 1) * r):
            return JSONResponse({"error": "overloaded"}, 503, {"retry-after": str(retry_after)} if retry_after else {})

    @app.post("/v1/chat/completions")
    async def oai(req: Request):
        b = await req.json()
        if (bad := await admit(b["model"])):
            return bad
        usage = {"prompt_tokens": 100, "completion_tokens": 50}
        if b.get("stream"):
            async def gen():
                for w in ("fake", " reply"):
                    yield "data: " + json.dumps({"choices": [{"index": 0, "delta": {"content": w}, "finish_reason": None}]}) + "\n\n"
                    await asyncio.sleep(0.005)
                yield "data: " + json.dumps({"choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]}) + "\n\n"
                yield "data: " + json.dumps({"choices": [], "usage": usage}) + "\n\n"
                yield "data: [DONE]\n\n"
            return StreamingResponse(gen(), media_type="text/event-stream")
        return {"id": "c", "model": b["model"], "usage": usage, "choices": [
            {"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": "fake reply"}}]}

    @app.post("/v1/messages")
    async def anth(req: Request):
        b = await req.json()
        if (bad := await admit(b["model"])):
            return bad
        return {"id": "m", "model": b["model"], "stop_reason": "end_turn", "content": [{"type": "text", "text": "fake reply"}],
                "usage": {"input_tokens": 100, "output_tokens": 50}}

    @app.get("/_stats")
    async def stats(): return calls

    @app.post("/_reset")
    async def reset(): calls.clear(); return {}
    return app


if __name__ == "__main__":
    import uvicorn
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, default=18081)
    p.add_argument("--latency-ms", type=float, default=50)
    p.add_argument("--fail", default="", help="model=rate,model=rate")
    p.add_argument("--retry-after", type=int)
    a = p.parse_args()
    f = {k: float(v) for k, v in (kv.split("=") for kv in a.fail.split(",") if kv)}
    uvicorn.run(make_app(a.latency_ms, f, a.retry_after), host="127.0.0.1", port=a.port, log_level="warning")
