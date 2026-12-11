import json, pytest, httpx
from fastapi import FastAPI, Request, Response
from llm_bridge import translate as T
from llm_bridge.mcp import MCPClient, agent_loop

H = {"Authorization": "Bearer sk-test"}


@pytest.mark.asyncio
async def test_chat_translates_to_anthropic_and_back(env):
    c, store, calls = env
    r = await c.post("/v1/chat/completions", headers=H, json={"model": "claude-x", "messages": [
        {"role": "system", "content": "be brief"}, {"role": "user", "content": "hello"}]})
    assert r.json()["choices"][0]["message"]["content"] == "echo:hello|history=1"
    sent = calls[0][1]
    assert sent["system"] == "be brief" and sent["max_tokens"] == 1024  # system hoisted, required max_tokens defaulted
    assert r.json()["usage"]["total_tokens"] == 150


@pytest.mark.asyncio
async def test_tool_call_round_trip_merges_results(env):
    c, _, calls = env
    tools = [{"type": "function", "function": {"name": "get_weather", "parameters": {"type": "object"}}}]
    r1 = await c.post("/v1/chat/completions", headers=H, json={"model": "claude-x", "tools": tools,
                      "messages": [{"role": "user", "content": "weather?"}]})
    msg = r1.json()["choices"][0]["message"]
    assert r1.json()["choices"][0]["finish_reason"] == "tool_calls"
    tc = msg["tool_calls"][0]
    r2 = await c.post("/v1/chat/completions", headers=H, json={"model": "claude-x", "messages": [
        {"role": "user", "content": "weather?"}, msg, {"role": "tool", "tool_call_id": tc["id"], "content": "sunny"}]})
    assert r2.json()["choices"][0]["message"]["content"] == "It is sunny"
    assert calls[-1][1]["messages"][-1]["content"][0]["type"] == "tool_result"


def test_parallel_tool_results_share_one_user_turn():
    out = T.openai_to_anthropic({"model": "claude-x", "messages": [
        {"role": "user", "content": "x"},
        {"role": "assistant", "content": None, "tool_calls": [
            {"id": "a", "function": {"name": "f", "arguments": "{}"}}, {"id": "b", "function": {"name": "g", "arguments": "{}"}}]},
        {"role": "tool", "tool_call_id": "a", "content": "1"}, {"role": "tool", "tool_call_id": "b", "content": "2"}]})
    assert len(out["messages"]) == 3 and len(out["messages"][2]["content"]) == 2


@pytest.mark.asyncio
async def test_streaming_tool_call_deltas(env):
    c, _, _ = env
    async with c.stream("POST", "/v1/chat/completions", headers=H, json={"model": "claude-x", "stream": True,
                        "messages": [{"role": "user", "content": "w"}]}) as r:
        lines = [l async for l in r.aiter_lines() if l.startswith("data: ")]
    chunks = [json.loads(l[6:]) for l in lines if l != "data: [DONE]"]
    args = "".join(tc["function"].get("arguments", "") for ch in chunks
                   for tc in ch["choices"][0]["delta"].get("tool_calls", []))
    assert json.loads(args) == {"city": "SF"} and chunks[-1]["choices"][0]["finish_reason"] == "tool_calls"
    assert lines[-1] == "data: [DONE]"


@pytest.mark.asyncio
async def test_responses_previous_response_id_session(env):
    c, store, calls = env
    r1 = await c.post("/v1/responses", headers=H, json={"model": "claude-x", "input": "one", "instructions": "sys"})
    r2 = await c.post("/v1/responses", headers=H, json={"model": "claude-x", "input": "two",
                      "previous_response_id": r1.json()["id"]})
    # history = sys + user(one) + assistant + user(two); system is hoisted so Anthropic sees 3 messages
    assert r2.json()["output_text"] == "echo:two|history=3"
    assert (await c.post("/v1/responses", headers=H, json={"model": "claude-x", "input": "x",
            "previous_response_id": "resp_nope"})).status_code == 404


@pytest.mark.asyncio
async def test_rate_limit_and_usage_logging(env):
    c, store, _ = env
    codes = [(await c.post("/v1/chat/completions", headers=H, json={"model": "gpt-4o",
              "messages": [{"role": "user", "content": "q"}]})).status_code for _ in range(7)]
    assert codes == [200] * 5 + [429] * 2
    rows = await store.usage_summary()
    n, ptok, usd = sum(r["requests"] for r in rows), sum(r["prompt_tokens"] for r in rows), sum(r["cost_usd"] for r in rows)
    assert n == 5 and ptok == 50 and usd > 0
    assert (await c.post("/v1/chat/completions", json={"model": "gpt-4o", "messages": []})).status_code == 401


@pytest.mark.asyncio
async def test_budget_cutoff(env):
    c, store, _ = env
    await store.create_key("sk-poor", "x", rpm=100, budget=0.0001)
    h = {"Authorization": "Bearer sk-poor"}
    body = {"model": "claude-x", "messages": [{"role": "user", "content": "q"}]}
    assert (await c.post("/v1/chat/completions", headers=h, json=body)).status_code == 200  # 100in+50out > budget
    assert (await c.post("/v1/chat/completions", headers=h, json=body)).status_code == 402


@pytest.mark.asyncio
async def test_anthropic_front_door_serves_openai_model(env):
    c, _, calls = env
    r = await c.post("/v1/messages", headers={"x-api-key": "sk-test"}, json={"model": "gpt-4o", "max_tokens": 10,
                     "system": "s", "messages": [{"role": "user", "content": "hi"}]})
    assert r.json()["content"][0]["text"] == "hi from openai"
    assert calls[-1][0] == "openai" and calls[-1][1]["messages"][0] == {"role": "system", "content": "s"}


def mcp_server(state):
    m = FastAPI()

    @m.post("/token")
    async def token(req: Request):
        state["token_calls"] += 1
        return {"access_token": f"tok{state['token_calls']}", "expires_in": 300}

    @m.post("/mcp")
    async def rpc(req: Request):
        if req.headers.get("authorization") != f"Bearer tok{state['token_calls']}" or state.get("revoke"):
            state["revoke"] = False
            return Response(status_code=401)
        b = await req.json()
        if b["method"] == "tools/list":
            res = {"tools": [{"name": "get_weather", "description": "d", "inputSchema": {"type": "object"}}]}
        else:
            state["calls"].append(b["params"])
            res = {"content": [{"type": "text", "text": "sunny"}]}
        return {"jsonrpc": "2.0", "id": b["id"], "result": res}
    return m


@pytest.mark.asyncio
async def test_mcp_oauth_client_credentials_agent_loop(env):
    c, _, _ = env
    state = {"token_calls": 0, "calls": []}
    srv = httpx.AsyncClient(transport=httpx.ASGITransport(app=mcp_server(state)), base_url="http://mcp")
    mcp = MCPClient("http://mcp/mcp", srv, oauth={"token_url": "http://mcp/token", "client_id": "i", "client_secret": "s"})

    async def complete(req):
        return (await c.post("/v1/chat/completions", headers=H, json=req)).json()
    resp, msgs = await agent_loop(complete, mcp, [{"role": "user", "content": "weather?"}], "claude-x")
    assert resp["choices"][0]["message"]["content"] == "It is sunny"
    assert state["calls"] == [{"name": "get_weather", "arguments": {"city": "SF"}}] and state["token_calls"] == 1
    state["revoke"] = True   # server rejects the cached token once; client must refresh and retry
    assert await mcp.call("get_weather", {}) == "sunny" and state["token_calls"] == 2
