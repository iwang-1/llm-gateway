"""Read upstream server-sent events and require an explicit completion marker."""
import json

from .translate import StreamTranslator


class StreamFailure(Exception):
    """An interrupted response that must never be cached as complete."""


async def _data(lines):
    parts = []
    async for line in lines:
        if line == "":
            if parts:
                yield "\n".join(parts)
                parts.clear()
        elif line.startswith("data:"):
            parts.append(line[5:].removeprefix(" "))


async def chat_events(lines, *, anthropic, include_usage, usage):
    translator = StreamTranslator()
    emitted = False
    async for data in _data(lines):
        if not anthropic and data == "[DONE]":
            break
        try:
            event = json.loads(data)
            if "error" in event or event.get("type") == "error":
                raise StreamFailure("upstream reported an error")
            if anthropic:
                if event.get("type") == "message_stop":
                    break
                tokens = (event["message"] if event.get("type") == "message_start" else event).get("usage") or {}
                usage["in"] = tokens.get("input_tokens", usage.get("in", 0))
                usage["out"] = tokens.get("output_tokens", usage.get("out", 0))
                chunk = translator.feed(event)
            else:
                if event.get("usage"):
                    usage["in"] = event["usage"].get("prompt_tokens", 0)
                    usage["out"] = event["usage"].get("completion_tokens", 0)
                chunk = None
                if event.get("choices") or (include_usage and event.get("usage")):
                    # Normalize multiline SSE to one data line.
                    chunk = "data: " + json.dumps(event) + "\n\n"
        except (ValueError, KeyError, TypeError, AttributeError) as exc:
            raise StreamFailure("malformed upstream event") from exc
        if chunk:
            emitted = True
            yield chunk
    else:
        raise StreamFailure("upstream closed before the completion marker")
    if not emitted:
        raise StreamFailure("upstream returned an empty stream")
    yield "data: [DONE]\n\n"
