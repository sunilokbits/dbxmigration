"""Parallel validation (server), 429 retry in the model gateway, and the
client pools for AI conversion / validation."""
import os
import threading
import time
from unittest import mock

import pytest

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _read(rel):
    with open(os.path.join(HERE, rel), encoding="utf-8") as f:
        return f.read()


USER = {"email": "t@example.com", "role": "Admin", "display_name": "T"}


@pytest.fixture
def client():
    from app import app
    app.config["TESTING"] = True
    with mock.patch("routes.auth.get_current_user", return_value=USER), \
         mock.patch("routes.validate.log_action"):
        yield app.test_client()


def test_validate_runs_objects_in_parallel_and_keeps_order(client):
    import notebook_validator as nv
    active, peak, lock = [0], [0], threading.Lock()

    def slow(name, *a, **k):
        with lock:
            active[0] += 1
            peak[0] = max(peak[0], active[0])
        time.sleep(0.15)
        with lock:
            active[0] -= 1
        if name == "bad":
            raise RuntimeError("boom")
        return {"name": name, "object_type": "", "status": nv.PASS, "read_only": True,
                "checks": [nv._chk("x", "X", nv.PASS, "ok")]}

    objs = [{"name": f"o{i}", "code": "x=1", "source_sql": "SELECT 1"} for i in range(12)]
    objs[5]["name"] = "bad"
    with mock.patch.object(nv, "static_validate", side_effect=slow):
        t0 = time.time()
        r = client.post("/api/v1/notebooks/validate", json={"objects": objs})
        took = time.time() - t0
    d = r.get_json()
    assert d["success"]
    names = [x["name"] for x in d["results"]]
    assert names == [o["name"] for o in objs]          # order kept
    assert d["results"][5]["status"] == nv.FAIL         # one crash isolated
    assert peak[0] > 1                                  # really parallel
    assert took < 12 * 0.15                             # faster than sequential


def test_gateway_retries_429_on_same_model_before_fallback():
    import model_gateway as mg

    class R:
        def __init__(self, code):
            self.status_code = code
            self.text = "rate limited" if code == 429 else ""
            self.headers = {"Retry-After": "0"} if code == 429 else {}

        def json(self):
            return {"choices": [{"message": {"content": "ok"}}], "usage": {}}

    seq = [R(429), R(429), R(200)]
    calls = []

    def post(url, **k):
        calls.append(url)
        return seq.pop(0)

    with mock.patch.object(mg, "_host", return_value="https://h"), \
         mock.patch.object(mg, "_tokens", return_value=["t"]), \
         mock.patch.object(mg.requests, "post", side_effect=post), \
         mock.patch.object(mg.time, "sleep"):
        try:
            out = mg.invoke("databricks-claude-sonnet-5", {"messages": []}, feature="t", fallback=False)
        except TypeError:
            out = mg.invoke("databricks-claude-sonnet-5", {"messages": []})
    assert out["endpoint"] == "databricks-claude-sonnet-5"
    assert len(calls) == 3 and all("sonnet-5" in c for c in calls)


def test_rate_wait_bounds():
    import model_gateway as mg
    assert mg._rate_wait(1, "3") == 3.0
    assert mg._rate_wait(1, "999") == 20.0
    assert 2.0 <= mg._rate_wait(1) <= 3.0
    assert mg._rate_wait(9) == 20.0


def test_close_thread_connection_is_safe_without_connection():
    import dbsql_client
    dbsql_client.close_thread_connection()  # no connection -> no error
    c = mock.MagicMock()
    dbsql_client._local.conn = c
    dbsql_client._open_connections.append(c)
    dbsql_client.close_thread_connection()
    c.close.assert_called_once()
    assert c not in dbsql_client._open_connections
    assert dbsql_client._local.conn is None


def test_ai_convert_is_a_bounded_parallel_pool():
    js = _read("static/supplementary.js")
    body = js[js.index("window.aiConvertSelected"):js.index("Override dlCode")]
    assert "AI_CONVERT_CONCURRENCY" in js
    assert "for(var i = 0; i < sel.length; i++)" not in body   # no sequential loop
    assert "Promise.all(workers)" in body
    assert "slots[i]" in body                                   # order kept


def test_validation_client_uses_bounded_pool():
    js = _read("static/validate.js")
    assert "const VAL_CONCURRENCY = 10" in js
    va = js[js.index("async function validateAll"):]
    assert "await Promise.all(jobs)" not in va      # no unbounded fan-out over all notebooks
    assert "_valPool(jobs, VAL_CONCURRENCY" in js
    assert "VAL_CONCURRENCY, async i =>" in js and "_valAutopilot(i, opts)" in js


def test_clear_buttons_on_both_pages_share_one_reset():
    html = _read("templates/index.html")
    js = _read("static/supplementary.js")
    assert 'id="btnClearConv"' in html and 'id="btnClearDeploy"' in html
    assert html.count('onclick="msClearConversion()"') == 2
    body = js[js.index("window.msClearConversion"):]
    for needle in ("HELPER_RESULT = null", "VALIDATION = null", "AI_RESULTS = []",
                   "removeItem('ms_helper_result')", "removeItem('ms_validation')",
                   "updDeployList()", "confirm("):
        assert needle in body, needle
