import json

import httpx, pytest
from fastapi.testclient import TestClient
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from llm_bridge import telemetry
from llm_bridge.app import create_app
from llm_bridge.events import UsagePublisher
from console import api, sinks
from console.consumer import Listener
from memstore import MemoryStore


class Coll:
    def __init__(self): self.docs = {}
    def replace_one(self, f, d, upsert): self.docs[f["_id"]] = d


def fake_es(seen, status=201):
    def handle(req):
        seen.append((req.method, req.url.path, json.loads(req.content or b"null")))
        return httpx.Response(status, json={"hits": {"hits": [{"_source": {"id": "a", "text": "x"}}]}})
    return httpx.Client(transport=httpx.MockTransport(handle), base_url="http://es")


EVENT = {"id": "a", "model": "m1", "served_model": "m2", "provider": "openai", "cache": "miss"}


def test_request_produces_attempt_spans_and_a_usage_event():
    def upstream(req):
        if json.loads(req.content)["model"] == "gpt-a":
            return httpx.Response(503, text="secret provider body")
        return httpx.Response(200, json={"choices": [{"message": {"content": "hi"}}], "usage": {"prompt_tokens": 1, "completion_tokens": 2}})

    sent = []
    publisher = type("P", (), {"publish": lambda s, e: sent.append(e), "close": lambda s: None})()
    http = httpx.AsyncClient(transport=httpx.MockTransport(upstream))
    store = MemoryStore()
    app = create_app(store, "http://a", "http://o", http=http, fallbacks={"gpt-a": ["gpt-b"]}, publisher=publisher)
    spans = InMemorySpanExporter()
    telemetry.setup(app, http, {}, exporter=spans)
    with TestClient(app) as c:
        key = "gw-test-key"
        c.portal.call(store.create_key, key, "t", 1000)
        r = c.post("/v1/chat/completions", headers={"Authorization": f"Bearer {key}"},
                   json={"model": "gpt-a", "messages": [{"role": "user", "content": "private prompt"}]})
    assert r.status_code == 200
    attempts = [s for s in spans.get_finished_spans() if s.name == "upstream.attempt"]
    assert [(s.attributes["llm.model"], s.status.status_code.name) for s in attempts] == [("gpt-a", "ERROR"), ("gpt-b", "UNSET")]
    assert sent[0]["served_model"] == "gpt-b" and sent[0]["completion_tokens"] == 2
    everything = json.dumps(sent) + "".join(s.to_json() for s in spans.get_finished_spans())
    for secret in (key, "private prompt", "secret provider body"):
        assert secret not in everything


def test_publisher_without_a_broker_drops_and_returns():
    p = UsagePublisher("127.0.0.1", 1)
    p.publish(EVENT)
    p.close()
    assert p.dropped == 1


@pytest.mark.parametrize("status,acked", [(201, True), (503, False)])
def test_consumer_acks_only_after_both_stores_accept(status, acked):
    calls = []
    conn = type("C", (), {"ack": lambda s, i: calls.append("ack"), "nack": lambda s, i: calls.append("nack")})()
    frame = type("F", (), {"body": json.dumps(EVENT), "headers": {"ack": "1"}})()
    coll = Coll()
    Listener(conn, coll, fake_es([], status)).on_message(frame)
    assert calls == ["ack" if acked else "nack"] and list(coll.docs) == ["a"]


def test_search_queries_elasticsearch_and_hides_the_index_text():
    seen = []
    c = TestClient(api.create_app(Coll(), fake_es(seen, 200)))
    assert c.get("/api/search?q=openai miss").json() == [{"id": "a"}]
    assert seen[0][1] == f"/{sinks.INDEX}/_search" and seen[0][2]["query"]["match"]["text"]["query"] == "openai miss"
    assert c.get("/api/search?q=").status_code == 422
