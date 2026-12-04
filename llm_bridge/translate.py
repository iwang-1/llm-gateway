"""Translate between OpenAI chat-completions, OpenAI Responses, and Anthropic Messages shapes."""
import json


def _text_of(content):
    if isinstance(content, str):
        return content
    return "".join(p.get("text", "") for p in content if p.get("type") in ("text", "input_text", "output_text"))


def openai_to_anthropic(req: dict) -> dict:
    system, msgs = [], []
    for m in req["messages"]:
        role = m["role"]
        if role == "system":
            system.append(_text_of(m["content"]))
        elif role == "tool":
            block = {"type": "tool_result", "tool_use_id": m["tool_call_id"], "content": _text_of(m["content"])}
            if msgs and msgs[-1]["role"] == "user" and isinstance(msgs[-1]["content"], list) \
                    and msgs[-1]["content"][-1]["type"] == "tool_result":
                msgs[-1]["content"].append(block)  # Anthropic wants consecutive results in one user turn
            else:
                msgs.append({"role": "user", "content": [block]})
        elif role == "assistant" and m.get("tool_calls"):
            blocks = [{"type": "text", "text": _text_of(m["content"])}] if m.get("content") else []
            for tc in m["tool_calls"]:
                blocks.append({"type": "tool_use", "id": tc["id"], "name": tc["function"]["name"],
                               "input": json.loads(tc["function"]["arguments"] or "{}")})
            msgs.append({"role": "assistant", "content": blocks})
        else:
            msgs.append({"role": role, "content": _text_of(m["content"])})
    out = {"model": req["model"], "messages": msgs, "max_tokens": req.get("max_tokens") or 1024}
    if system:
        out["system"] = "\n".join(system)
    if req.get("temperature") is not None:
        out["temperature"] = req["temperature"]
    if req.get("tools"):
        out["tools"] = [{"name": t["function"]["name"], "description": t["function"].get("description", ""),
                         "input_schema": t["function"].get("parameters", {"type": "object", "properties": {}})}
                        for t in req["tools"]]
    return out


_STOP = {"end_turn": "stop", "max_tokens": "length", "tool_use": "tool_calls", "stop_sequence": "stop"}


def anthropic_to_openai(resp: dict) -> dict:
    text = "".join(b["text"] for b in resp["content"] if b["type"] == "text")
    calls = [{"id": b["id"], "type": "function",
              "function": {"name": b["name"], "arguments": json.dumps(b["input"])}}
             for b in resp["content"] if b["type"] == "tool_use"]
    msg = {"role": "assistant", "content": text or None}
    if calls:
        msg["tool_calls"] = calls
    u = resp.get("usage", {})
    return {"id": resp["id"], "object": "chat.completion", "model": resp["model"],
            "choices": [{"index": 0, "message": msg, "finish_reason": _STOP.get(resp.get("stop_reason"), "stop")}],
            "usage": {"prompt_tokens": u.get("input_tokens", 0), "completion_tokens": u.get("output_tokens", 0),
                      "total_tokens": u.get("input_tokens", 0) + u.get("output_tokens", 0)}}


def anthropic_to_responses(resp: dict) -> dict:
    """Anthropic Messages response -> OpenAI Responses `output` items."""
    output = []
    text = "".join(b["text"] for b in resp["content"] if b["type"] == "text")
    if text:
        output.append({"type": "message", "role": "assistant", "id": "msg_" + resp["id"],
                       "content": [{"type": "output_text", "text": text}]})
    for b in resp["content"]:
        if b["type"] == "tool_use":
            output.append({"type": "function_call", "call_id": b["id"], "name": b["name"],
                           "arguments": json.dumps(b["input"])})
    u = resp.get("usage", {})
    return {"object": "response", "model": resp["model"], "output": output, "output_text": text,
            "usage": {"input_tokens": u.get("input_tokens", 0), "output_tokens": u.get("output_tokens", 0)}}


def responses_input_to_messages(inp, instructions=None) -> list[dict]:
    """Responses `input` (string or item list) -> chat messages."""
    msgs = [{"role": "system", "content": instructions}] if instructions else []
    if isinstance(inp, str):
        return msgs + [{"role": "user", "content": inp}]
    for it in inp:
        t = it.get("type", "message")
        if t == "function_call_output":
            msgs.append({"role": "tool", "tool_call_id": it["call_id"], "content": it["output"]})
        elif t == "function_call":
            msgs.append({"role": "assistant", "content": None, "tool_calls": [
                {"id": it["call_id"], "type": "function",
                 "function": {"name": it["name"], "arguments": it["arguments"]}}]})
        else:
            msgs.append({"role": it["role"], "content": _text_of(it["content"])})
    return msgs


class StreamTranslator:
    """Stateful Anthropic stream event -> OpenAI chat.completion.chunk SSE line (tool-call index is carried across events)."""
    def __init__(self):
        self.tool_idx = -1

    def feed(self, ev):
        t, delta, fin = ev["type"], None, None
        if t == "content_block_start" and ev["content_block"]["type"] == "tool_use":
            self.tool_idx += 1
            cb = ev["content_block"]
            delta = {"tool_calls": [{"index": self.tool_idx, "id": cb["id"], "type": "function",
                                     "function": {"name": cb["name"], "arguments": ""}}]}
        elif t == "content_block_delta" and ev["delta"]["type"] == "text_delta":
            delta = {"content": ev["delta"]["text"]}
        elif t == "content_block_delta" and ev["delta"]["type"] == "input_json_delta":
            delta = {"tool_calls": [{"index": self.tool_idx, "function": {"arguments": ev["delta"]["partial_json"]}}]}
        elif t == "message_delta":
            delta, fin = {}, _STOP.get(ev["delta"].get("stop_reason"), "stop")
        else:
            return None
        return "data: " + json.dumps({"object": "chat.completion.chunk",
                                      "choices": [{"index": 0, "delta": delta, "finish_reason": fin}]}) + "\n\n"
