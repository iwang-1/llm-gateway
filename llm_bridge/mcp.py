"""Minimal MCP client over streamable-HTTP JSON-RPC, bearer or OAuth client-credentials auth, plus an agent loop."""
import json, time
import httpx


class MCPClient:
    def __init__(self, url, http: httpx.AsyncClient, bearer=None, oauth=None):
        """oauth = {"token_url","client_id","client_secret","scope"}"""
        self.url, self.http, self.bearer, self.oauth = url, http, bearer, oauth
        self._tok, self._exp, self._id = None, 0.0, 0

    async def _auth(self):
        if self.bearer:
            return {"Authorization": f"Bearer {self.bearer}"}
        if self.oauth:
            if time.time() > self._exp - 30:  # refresh slightly early
                r = await self.http.post(self.oauth["token_url"], data={
                    "grant_type": "client_credentials", "client_id": self.oauth["client_id"],
                    "client_secret": self.oauth["client_secret"], "scope": self.oauth.get("scope", "")})
                r.raise_for_status()
                j = r.json()
                self._tok, self._exp = j["access_token"], time.time() + j.get("expires_in", 300)
            return {"Authorization": f"Bearer {self._tok}"}
        return {}

    async def rpc(self, method, params=None):
        self._id += 1
        r = await self.http.post(self.url, headers=await self._auth(),
                                 json={"jsonrpc": "2.0", "id": self._id, "method": method, "params": params or {}})
        if r.status_code == 401 and self.oauth:   # token revoked early: refresh once
            self._exp = 0
            r = await self.http.post(self.url, headers=await self._auth(),
                                     json={"jsonrpc": "2.0", "id": self._id, "method": method, "params": params or {}})
        r.raise_for_status()
        j = r.json()
        if "error" in j:
            raise RuntimeError(j["error"]["message"])
        return j["result"]

    async def list_tools_openai(self):
        tools = (await self.rpc("tools/list"))["tools"]
        return [{"type": "function", "function": {"name": t["name"], "description": t.get("description", ""),
                                                  "parameters": t.get("inputSchema", {"type": "object"})}} for t in tools]

    async def call(self, name, args) -> str:
        res = await self.rpc("tools/call", {"name": name, "arguments": args})
        text = "".join(c.get("text", "") for c in res.get("content", []))
        return ("ERROR: " + text) if res.get("isError") else text


async def agent_loop(complete, mcp: MCPClient, messages, model, max_steps=6):
    """complete(req)->openai response. Runs model->tool->model until no tool calls or max_steps."""
    tools = await mcp.list_tools_openai()
    for _ in range(max_steps):
        resp = await complete({"model": model, "messages": messages, "tools": tools})
        msg = resp["choices"][0]["message"]
        messages.append(msg)
        if not msg.get("tool_calls"):
            return resp, messages
        for tc in msg["tool_calls"]:
            try:
                out = await mcp.call(tc["function"]["name"], json.loads(tc["function"]["arguments"] or "{}"))
            except Exception as e:  # surface tool failures to the model instead of killing the run
                out = f"ERROR: {e}"
            messages.append({"role": "tool", "tool_call_id": tc["id"], "content": out})
    raise RuntimeError("agent loop exceeded max_steps")
