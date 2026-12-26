"""`uvicorn console.api:app`: recent events from MongoDB, search from Elasticsearch, and the built Vue page.
It has no login, so bind it to localhost."""
import pathlib

from fastapi import FastAPI, Query
from fastapi.staticfiles import StaticFiles

from . import sinks


def create_app(coll, es) -> FastAPI:
    app = FastAPI()

    @app.get("/api/events")
    def events(limit: int = Query(50, ge=1, le=500)):
        return list(coll.find({}, {"_id": 0}).sort("ts", -1).limit(limit))

    @app.get("/api/summary")
    def summary():
        group = {"$group": {"_id": "$served_model", "requests": {"$sum": 1}, "latency_ms": {"$avg": "$latency_ms"},
                            "tokens": {"$sum": {"$add": ["$prompt_tokens", "$completion_tokens"]}}}}
        return [{"model": r.pop("_id"), **r} for r in coll.aggregate([group, {"$sort": {"requests": -1}}])]

    @app.get("/api/search")
    def search(q: str = Query(min_length=1, max_length=200), limit: int = Query(50, ge=1, le=500)):
        body = {"size": limit, "query": {"match": {"text": {"query": q, "operator": "and"}}}, "sort": [{"ts": "desc"}]}
        r = es.post(f"/{sinks.INDEX}/_search", json=body)
        r.raise_for_status()
        return [{k: v for k, v in h["_source"].items() if k != "text"} for h in r.json()["hits"]["hits"]]

    dist = pathlib.Path(__file__).parent / "web" / "dist"
    if dist.is_dir():
        app.mount("/", StaticFiles(directory=dist, html=True))
    return app


def __getattr__(name):  # build the real app only when uvicorn asks for it
    if name == "app":
        return create_app(sinks.mongo(), sinks.elastic())
    raise AttributeError(name)
