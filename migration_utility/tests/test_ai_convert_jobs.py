"""AI conversion as background jobs: only 35 of 85 objects came back when every
conversion was one long request (proxy timeouts / rate limits dropped the rest)."""
import os
import time
from unittest import mock

import pytest

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
USER = {"email": "a@t.com", "role": "Admin", "display_name": "A"}


@pytest.fixture
def client(tmp_path, monkeypatch):
    import routes.convert as rc
    monkeypatch.setattr(rc, "_JOB_DIR", str(tmp_path))
    # the job thread must not look up the configured source (that reaches the workspace in CI)
    import routes.validate as rv
    monkeypatch.setattr(rv, "_source_type", lambda: "sqlserver")
    from app import app
    app.config["TESTING"] = True
    with mock.patch("routes.auth.get_current_user", return_value=USER):
        yield app.test_client(), rc


def _wait(c, job_id, timeout=20):
    end = time.time() + timeout
    while time.time() < end:
        d = c.post("/api/v1/convert/ai-convert/status", json={"job_id": job_id}).get_json()
        if d.get("done"):
            return d
        time.sleep(0.05)
    raise AssertionError("job did not finish")


def test_job_runs_in_background_and_returns_the_notebook(client):
    import threading
    c, rc = client
    release = threading.Event()

    def slow(*a, **k):
        release.wait(10)                      # the model "answers" only when the test says so
        return {"success": True, "pyspark_code": "x = 1\n"}
    with mock.patch.object(rc, "ai_convert", slow):
        d = c.post("/api/v1/convert/ai-convert/start", json={"name": "dbo.v", "code": "CREATE VIEW v AS SELECT 1 a",
                                                              "object_type": "view"}).get_json()
        assert d["success"] and len(d["job_id"]) == 32      # returned while the model is still busy
        assert c.post("/api/v1/convert/ai-convert/status", json={"job_id": d["job_id"]}).get_json()["done"] is False
        release.set()
        res = _wait(c, d["job_id"])
    assert res["result"] == {"success": True, "pyspark_code": "x = 1\n"}


def test_job_errors_come_back_as_results(client):
    c, rc = client
    def boom(*a, **k):
        raise RuntimeError("No model could answer (HTTP 429)")
    with mock.patch.object(rc, "ai_convert", boom):
        d = c.post("/api/v1/convert/ai-convert/start", json={"name": "dbo.v", "code": "SELECT 1"}).get_json()
        res = _wait(c, d["job_id"])
    assert res["result"]["success"] is False and "429" in res["result"]["error"]


def test_unknown_and_bad_job_ids(client):
    c, _ = client
    assert c.post("/api/v1/convert/ai-convert/status", json={"job_id": "../etc"}).status_code == 400
    d = c.post("/api/v1/convert/ai-convert/status", json={"job_id": "a" * 32}).get_json()
    assert d["done"] and "interrupted" in d["result"]["error"]


def test_other_users_cannot_read_a_job(client):
    c, rc = client
    with mock.patch.object(rc, "ai_convert", lambda *a, **k: {"success": True, "pyspark_code": "secret"}):
        d = c.post("/api/v1/convert/ai-convert/start", json={"name": "dbo.v", "code": "SELECT 1"}).get_json()
        _wait(c, d["job_id"])
    other = dict(USER, email="b@t.com")
    with mock.patch("routes.auth.get_current_user", return_value=other):
        r = c.post("/api/v1/convert/ai-convert/status", json={"job_id": d["job_id"]})
    assert r.status_code == 404


def test_client_uses_jobs_retries_and_shows_failures():
    with open(os.path.join(HERE, "static/supplementary.js"), encoding="utf-8") as f:
        js = f.read()
    body = js[js.index("window.aiConvertSelected"):js.index("Override dlCode")]
    assert "/api/v1/convert/ai-convert/start" in body and "/api/v1/convert/ai-convert/status" in body
    assert "retryWorker" in body                       # automatic second pass
    assert "_showAiFailures(errors)" in body and "Retry failed" in js
    assert "aiConvertSelected(window.AI_FAILED)" in js


def test_rate_limit_retries_raised():
    import model_gateway as mg
    assert mg._RATE_RETRIES >= 5
