"""llm_bridge.main run for real: uvicorn serving the gateway over HTTP, a fake upstream over HTTP, real Redis and Postgres."""
import json, os, socket, subprocess, sys, time
from pathlib import Path
import httpx, pytest
from conftest import PG, REDIS

ROOT = Path(__file__).parent.parent
PY = sys.executable


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_up(url):
    for _ in range(100):
        try:
            return httpx.get(url, timeout=1)
        except httpx.TransportError:
            time.sleep(0.1)
    raise RuntimeError(f"{url} did not come up")


@pytest.fixture
def stack(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", PG)
    monkeypatch.setenv("REDIS_URL", REDIS)
    up_port, gw_port = free_port(), free_port()
    up = subprocess.Popen([PY, str(ROOT / "scripts/fake_upstream.py"), "--port", str(up_port), "--latency-ms", "5",
                           "--fail", "gpt-primary=1"])
    env = {**os.environ, "OPENAI_BASE_URL": f"http://127.0.0.1:{up_port}", "ANTHROPIC_BASE_URL": f"http://127.0.0.1:{up_port}",
           "FALLBACKS": json.dumps({"gpt-primary": ["gpt-backup"]}), "CACHE_TTL": "60", "ADMIN_KEY": "adm", "BACKOFF_BASE": "0.01"}
    gw = subprocess.Popen([PY, "-m", "uvicorn", "llm_bridge.main:app", "--port", str(gw_port), "--log-level", "warning"],
                          cwd=ROOT, env=env)
    try:
        wait_up(f"http://127.0.0.1:{up_port}/_stats")
        wait_up(f"http://127.0.0.1:{gw_port}/docs")
        yield f"http://127.0.0.1:{gw_port}", f"http://127.0.0.1:{up_port}"
    finally:
        for p in (gw, up):
            p.terminate(); p.wait(10)


@pytest.mark.real
@pytest.mark.skipif(os.getenv("REQUIRE_SERVICES") != "1", reason="use scripts/with-services.sh")
def test_main_serves_fallback_cache_summary_and_create_key_script(stack):
    gw, up = stack
    subprocess.run([PY, str(ROOT / "scripts/create_key.py"), "sk-main-test", "main-test", "1000", "5"], check=True, cwd=ROOT)
    H = {"Authorization": "Bearer sk-main-test"}
    body = {"model": "gpt-primary", "messages": [{"role": "user", "content": f"unique {time.time()}"}]}
    r1 = httpx.post(gw + "/v1/chat/completions", headers=H, json=body)
    r2 = httpx.post(gw + "/v1/chat/completions", headers=H, json=body)
    assert r1.status_code == 200, r1.text
    assert r1.headers["x-gateway-served-by"] == "gpt-backup" and r1.headers["x-gateway-attempts"] == "2"
    assert r2.headers["x-gateway-cache"] == "hit"
    assert httpx.get(up + "/_stats").json() == {"gpt-primary": 1, "gpt-backup": 1}   # the hit never reached the upstream
    with httpx.stream("POST", gw + "/v1/chat/completions", headers=H, json={**body, "stream": True}) as s:
        lines = [l for l in s.iter_lines() if l.startswith("data: ")]
    assert lines[-1] == "data: [DONE]" and "fake" in lines[0]
    rows = httpx.get(gw + "/v1/usage/summary", headers=H).json()["rows"]
    assert rows[0]["owner"] == "main-test" and rows[0]["requests"] == 3 and rows[0]["fallbacks"] == 2 and rows[0]["cache_hits"] == 1
    assert httpx.get(gw + "/v1/usage/summary", headers={"Authorization": "Bearer nope"}).status_code == 401
