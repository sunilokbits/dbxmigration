"""Job diagnostics: status mapping, filters, root cause and cascade logic, routes."""

import os
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import job_diagnostics as jd


def _run(rid, lc="TERMINATED", rs="SUCCESS", name="Migration Studio - Azure SQL - banking.Account", start=1_000_000):
    return {"run_id": rid, "job_id": 7, "run_name": name, "state": {"life_cycle_state": lc, "result_state": rs},
            "start_time": start, "end_time": start + 60_000}


class TestStatusAndFilters(unittest.TestCase):
    def test_status_mapping(self):
        cases = {("TERMINATED", "SUCCESS"): "success", ("TERMINATED", "FAILED"): "failed",
                 ("TERMINATED", "TIMEDOUT"): "failed", ("TERMINATED", "CANCELED"): "canceled",
                 ("RUNNING", ""): "running", ("QUEUED", ""): "pending", ("INTERNAL_ERROR", ""): "failed"}
        for (lc, rs), want in cases.items():
            self.assertEqual(jd.run_status({"state": {"life_cycle_state": lc, "result_state": rs}}), want, (lc, rs))

    def test_filter_and_summary(self):
        runs = [jd.slim_run(r, "https://h") for r in (
            _run(1), _run(2, rs="FAILED"), _run(3, lc="RUNNING", rs=""), _run(4, name="adhoc notebook"))]
        self.assertEqual([r["run_id"] for r in jd.filter_runs(runs, "failed")], [2])
        self.assertEqual(len(jd.filter_runs(runs, "all", migration_only=True)), 3)
        self.assertEqual([r["run_id"] for r in jd.filter_runs(runs, "all", q="adhoc")], [4])
        s = jd.summarize_runs(runs)
        self.assertEqual((s["total"], s["success"], s["failed"], s["running"], s["success_rate"]), (4, 2, 1, 1, 66.7))
        self.assertEqual(runs[0]["url"], "https://h/#job/7/run/1")


class TestClassify(unittest.TestCase):
    def test_rules(self):
        want = {
            "com.microsoft.sqlserver.jdbc.SQLServerException: Login failed for user 'etl'.": "SOURCE_AUTH",
            "Client with IP address '20.1.2.3' is not allowed to access the server.": "SOURCE_NETWORK",
            "[TABLE_OR_VIEW_NOT_FOUND] The table or view `dbx_bronze`.`azuresql`.`x` cannot be found.": "OBJECT_NOT_FOUND",
            "PERMISSION_DENIED: User does not have USE SCHEMA on Schema 'dbx_silver.azuresql'": "PERMISSION",
            "io.delta.exceptions.ConcurrentAppendException: Files were added": "CONCURRENCY",
            "java.lang.OutOfMemoryError: Java heap space": "MEMORY",
            "Update 1234 is FAILED": "PIPELINE",
            "Something odd happened": "UNCLASSIFIED",
        }
        for text, cat in want.items():
            self.assertEqual(jd.classify(text)["category"], cat, text)
        self.assertNotEqual(jd.classify("Run 1049879282037123 ended")["category"], "PERMISSION")


class TestDiagnosis(unittest.TestCase):
    def test_root_task_and_cascade(self):
        run = _run(9, rs="FAILED")
        run["tasks"] = [
            {"task_key": "extract", "run_id": 91, "state": {"life_cycle_state": "TERMINATED", "result_state": "FAILED"},
             "notebook_task": {"notebook_path": "/x/01"}, "start_time": 1_000_000, "end_time": 1_030_000},
            {"task_key": "bronze_silver", "run_id": 92, "depends_on": [{"task_key": "extract"}],
             "state": {"life_cycle_state": "TERMINATED", "result_state": "UPSTREAM_FAILED"},
             "pipeline_task": {"pipeline_id": "p1"}},
        ]
        outs = {91: {"error": "SQLServerException: Login failed for user 'etl'.", "error_trace": "Traceback ..."}}
        hist = [jd.slim_run(_run(8)), jd.slim_run(_run(7))]
        d = jd.build_diagnosis(run, outs, hist, {}, "https://h")
        self.assertEqual(d["root_cause"]["task_key"], "extract")
        self.assertEqual(d["root_cause"]["category"], "SOURCE_AUTH")
        self.assertEqual((d["failed_tasks"], d["cascaded_tasks"]), (2, 1))
        self.assertIn("first failure", d["pattern"]["verdict"])
        self.assertEqual(d["actions"][0]["id"], "repair")
        self.assertIn("open_settings", [a["id"] for a in d["actions"]])
        self.assertEqual(d["actions"][-1]["id"], "open_run")

    def test_pipeline_error_events_feed_classification(self):
        run = _run(5, rs="FAILED")
        run["tasks"] = [{"task_key": "bronze_silver", "run_id": 51, "pipeline_task": {"pipeline_id": "p1"},
                         "state": {"life_cycle_state": "TERMINATED", "result_state": "FAILED",
                                   "state_message": "Pipeline update failed"}}]
        d = jd.build_diagnosis(run, {}, [], {"p1": ["Flow 'x' failed — AnalysisException: [DELTA_FAILED_TO_MERGE_FIELDS]"]})
        self.assertEqual(d["root_cause"]["category"], "SCHEMA")
        self.assertEqual(d["tasks"][0]["pipeline_errors"][0][:9], "Flow 'x' ")

    def test_success_has_no_root_cause(self):
        run = _run(3)
        run["tasks"] = [{"task_key": "extract", "run_id": 31, "state": {"life_cycle_state": "TERMINATED",
                                                                         "result_state": "SUCCESS"}}]
        d = jd.build_diagnosis(run, {}, [], {})
        self.assertIsNone(d["root_cause"])
        self.assertEqual([a["id"] for a in d["actions"]], ["open_run"])


USER = {"email": "a@t.com", "role": "Admin", "display_name": "A"}


class FakeClient:
    host = "https://h"

    def __init__(self, *a):
        pass

    last_call: dict = {}

    def list_runs(self, days=7, limit=150, job_id=None, start_ms=None, end_ms=None):
        FakeClient.last_call = {"days": days, "limit": limit, "start_ms": start_ms, "end_ms": end_ms}
        return [_run(1), _run(2, rs="FAILED")]

    def diagnose(self, run_id):
        return {"run": {"run_id": run_id}, "tasks": [], "root_cause": None, "pattern": {}, "actions": []}

    def repair(self, run_id):
        return {"repair_id": 77}


@patch("routes.auth.get_current_user", return_value=USER)
@patch("routes.healer._jd_client", return_value=FakeClient())
class TestRoutes(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import app as flask_app
        cls.client = flask_app.app.test_client()

    def test_runs_filtered(self, *_):
        d = self.client.get("/api/v1/healer/runs?status=failed").get_json()
        self.assertTrue(d["success"])
        self.assertEqual([r["run_id"] for r in d["runs"]], [2])
        self.assertEqual(d["summary"]["total"], 2)
        self.assertEqual(self.client.get("/api/v1/healer/runs?status=bogus").status_code, 400)

    def test_custom_range(self, *_):
        d = self.client.get("/api/v1/healer/runs?status=all&start_ms=1000&end_ms=5000").get_json()
        self.assertTrue(d["success"])
        self.assertEqual(FakeClient.last_call["start_ms"], 1000)
        self.assertEqual(FakeClient.last_call["end_ms"], 5000)
        self.assertGreaterEqual(FakeClient.last_call["limit"], 500)
        self.assertEqual(self.client.get("/api/v1/healer/runs?start_ms=5000&end_ms=1000").status_code, 400)
        self.assertEqual(self.client.get("/api/v1/healer/runs?start_ms=abc").status_code, 400)

    def test_diagnosis_and_repair(self, *_):
        self.assertTrue(self.client.get("/api/v1/healer/runs/5/diagnosis").get_json()["success"])
        d = self.client.post("/api/v1/healer/runs/5/repair", json={}).get_json()
        self.assertEqual(d.get("repair_id"), 77, d)

    def test_ai_diagnosis_uses_gateway_and_hides_status(self, *_):
        import model_gateway as mg
        out = {"text": "## Root cause\nempty bronze_catalog", "endpoint": "databricks-claude-opus-5",
               "note": "Claude Opus 5.5 could not be used", "usage": {}}
        with patch.object(mg, "chat_models", return_value=[{"name": "databricks-claude-opus-5-5"}]), \
                patch.object(mg, "invoke", return_value=out) as inv:
            d = self.client.post("/api/v1/healer/runs/5/ai-diagnosis", json={"question": "why?"}).get_json()
        self.assertTrue(d["success"], d)
        self.assertEqual(d["model_display"], "Claude Opus 5")
        self.assertEqual(inv.call_args[0][0], "databricks-claude-opus-5-5")
        self.assertIn("why?", inv.call_args[0][1]["messages"][1]["content"])
        with patch.object(mg, "chat_models", return_value=[]), \
                patch.object(mg, "invoke", side_effect=mg.ModelError("x -> HTTP 403", 403)):
            r = self.client.post("/api/v1/healer/runs/5/ai-diagnosis", json={})
        self.assertEqual(r.status_code, 502)


class TestParameters(unittest.TestCase):
    def test_job_params_resolved_and_secrets_hidden(self):
        run = {"job_parameters": [{"name": "bronze_catalog", "value": ""}, {"name": "password_b64", "value": "c2Vj"}],
               "tasks": [{"task_key": "reconciliation", "notebook_task": {"base_parameters": {
                   "bronze_catalog": "{{job.parameters.bronze_catalog}}", "token": "abc"}}}]}
        p = jd.run_parameters(run)
        flat = str(p)
        self.assertNotIn("c2Vj", flat)
        self.assertNotIn("abc", flat)
        self.assertIn("bronze_catalog", flat)


if __name__ == "__main__":
    unittest.main()
