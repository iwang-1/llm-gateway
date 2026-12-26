"""Where usage events are kept: MongoDB holds the records, Elasticsearch answers free-text search over them."""
import os

import httpx
from pymongo import MongoClient

INDEX = "llm-usage"
MAPPINGS = {"mappings": {"properties": {
    "ts": {"type": "date"}, "model": {"type": "keyword"}, "served_model": {"type": "keyword"}, "provider": {"type": "keyword"},
    "cache": {"type": "keyword"}, "key_hash": {"type": "keyword"}, "latency_ms": {"type": "integer"},
    "text": {"type": "text"}}}}


def mongo(env=os.environ):
    return MongoClient(env.get("MONGO_URL", "mongodb://localhost:27017"), serverSelectionTimeoutMS=5000).console.usage


def elastic(env=os.environ):
    return httpx.Client(base_url=env.get("ELASTIC_URL", "http://localhost:9200"), timeout=10)


def ensure_index(es):
    if es.head(f"/{INDEX}").status_code == 404:
        es.put(f"/{INDEX}", json=MAPPINGS).raise_for_status()


def save(event, coll, es):
    """Idempotent on event id, so a redelivered message changes nothing."""
    coll.replace_one({"_id": event["id"]}, {**event, "_id": event["id"]}, upsert=True)
    text = " ".join(str(event.get(k) or "") for k in ("model", "served_model", "provider", "cache"))
    es.put(f"/{INDEX}/_doc/{event['id']}", json={**event, "text": text}).raise_for_status()
