"""Real end to end check: requests through a running gateway must show up in Tempo, Prometheus, Grafana and the console.
Start the compose stack first (both files); this starts the fake upstream, the gateway, the consumer and the console."""
import os, subprocess, sys, time

import httpx

GRAFANA = "http://localhost:" + os.getenv("GRAFANA_PORT", "3000")
PG, REDIS = os.getenv("GATEWAY_PG_PORT", "55432"), os.getenv("GATEWAY_REDIS_PORT", "56379")

ENV = {**os.environ, "OPENAI_BASE_URL": "http://127.0.0.1:9100", "OPENAI_API_KEY": "fake", "ACTIVEMQ_HOST": "localhost",
       "OTEL_EXPORTER_OTLP_ENDPOINT": "http://localhost:4318", "ADMIN_KEY": "",
       "DATABASE_URL": f"postgresql://bridge:bridge@localhost:{PG}/bridge", "REDIS_URL": f"redis://localhost:{REDIS}/0"}


def run(*args):
    return subprocess.Popen([sys.executable, *args], env=ENV)


def wait(what, check, timeout=60):
    end = time.time() + timeout
    while True:
        try:
            out = check()
            if out:
                print("ok:", what)
                return out
        except (httpx.HTTPError, KeyError, IndexError):
            pass
        if time.time() > end:
            sys.exit(f"FAIL: {what}")
        time.sleep(1)


def main():
    procs = []
    try:
        for url in ("http://localhost:9200", GRAFANA + "/api/health", "http://localhost:3200/ready"):
            wait(url, lambda: httpx.get(url).status_code == 200, 120)
        procs.append(run("scripts/fake_upstream.py", "--port", "9100"))
        procs.append(run("-m", "uvicorn", "llm_bridge.main:app", "--host", "0.0.0.0", "--port", "8000", "--log-level", "warning"))
        procs.append(run("-m", "console.consumer"))
        procs.append(run("-m", "uvicorn", "console.api:app", "--port", "8100", "--log-level", "warning"))
        wait("gateway up", lambda: httpx.get("http://localhost:8000/healthz").status_code == 200)
        key = "gw-e2e-local"
        subprocess.check_call([sys.executable, "scripts/create_key.py", key, "e2e"], env=ENV)
        for i in range(5):
            httpx.post("http://localhost:8000/v1/chat/completions", headers={"Authorization": f"Bearer {key}"},
                       json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": f"hello {i}"}]}).raise_for_status()
        c = httpx.Client(base_url="http://localhost:8100")
        wait("5 events in MongoDB", lambda: len(c.get("/api/events").json()) >= 5)
        wait("Elasticsearch search", lambda: c.get("/api/search", params={"q": "gpt-4o-mini openai"}).json())
        wait("Vue page served", lambda: "Gateway console" in c.get("/").text)
        wait("traces in Tempo", lambda: httpx.get("http://localhost:3200/api/search", params={"q": '{name="upstream.attempt"}'}).json()["traces"])
        wait("metrics in Prometheus", lambda: httpx.get("http://localhost:9090/api/v1/query", params={"query": "sum(gateway_requests_total)"}).json()["data"]["result"])
        wait("dashboard in Grafana", lambda: httpx.get(GRAFANA + "/api/dashboards/uid/llm-gateway").status_code == 200)
    finally:
        for p in procs:
            p.terminate()


if __name__ == "__main__":
    main()
