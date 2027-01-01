"""Failure Forecast: statistics, risk scoring, workspace patterns, agent plan parsing, routes."""

import os
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import failure_forecast as ff

H = 3600 * 1000
DAY = 24 * H
NOW = 1_800_000_000_000


def run(name, status, i, dur_s=600, msg="", gap=DAY):
    st = NOW - (30 - i) * gap
    return {"run_id": 1000 + i, "job_id": 1, "run_name": "Migration Studio - Azure SQL - " + name, "status": status,
            "start_time": st, "end_time": st + dur_s * 1000, "duration_ms": dur_s * 1000, "state_message": msg,
            "url": "", "migration": True}


class TestStats(unittest.TestCase):
    def test_robust_z_and_theil_sen(self):
        self.assertGreater(ff.robust_z(1000, [100, 105, 98, 102, 101]), 10)
        self.assertAlmostEqual(ff.robust_z(101, [100, 105, 98, 102, 101]), 0, delta=0.5)
        self.assertAlmostEqual(ff.theil_sen([10, 20, 30, 40, 400]), 10, delta=0.01)

    def test_weighted_rate_prefers_recent(self):
        recent_fail, _ = ff.weighted_fail_rate(["success"] * 8 + ["failed"] * 2, 0.1)
        old_fail, _ = ff.weighted_fail_rate(["failed"] * 2 + ["success"] * 8, 0.1)
        self.assertGreater(recent_fail, old_fail)

    def test_job_key_merges_retries(self):
        self.assertEqual(ff.job_key("A  (retry 2)"), ff.job_key("A"))


class TestScoring(unittest.TestCase):
    def test_healthy_job_is_low(self):
        j = ff.score_job([run("ok", "success", i) for i in range(12)], 0.05, NOW)
        self.assertEqual(j["level"], "low")
        self.assertEqual(j["confidence"], "high")
        self.assertEqual(j["reasons"], [])

    def test_failing_streak_with_recurring_error_is_high(self):
        msg = "Login failed for user 'etl'"
        runs = [run("bad", "success", i) for i in range(6)] + [run("bad", "failed", 6 + i, msg=msg) for i in range(3)]
        j = ff.score_job(runs, 0.05, NOW)
        self.assertEqual(j["level"], "high")
        sig = [r["signal"] for r in j["reasons"]]
        self.assertIn("streak", sig)
        self.assertIn("recurring_error", sig)
        self.assertEqual(j["top_error"], "SOURCE_AUTH")
        self.assertEqual(j["last_failed_run_id"], 1008)

    def test_drift_and_duration_outlier(self):
        runs = [run("slow", "success", i, dur_s=600 + i * 120) for i in range(8)]
        j = ff.score_job(runs, 0.05, NOW)
        self.assertGreater(j["growth_pct"], 8)
        self.assertIn("drift", [r["signal"] for r in j["reasons"]])
        runs = [run("spike", "success", i, dur_s=600 + (i % 3)) for i in range(8)] + [run("spike", "success", 8, 6000)]
        self.assertIn("duration_anomaly", [r["signal"] for r in ff.score_job(runs, 0.05, NOW)["reasons"]])

    def test_overrun_for_live_run(self):
        runs = [run("live", "success", i) for i in range(6)]
        lr = run("live", "running", 6)
        lr["start_time"], lr["end_time"] = NOW - 3 * H, None
        j = ff.score_job(runs + [lr], 0.05, NOW)
        self.assertIn("overrun", [r["signal"] for r in j["reasons"]])


class TestWorkspace(unittest.TestCase):
    def test_control_chart_flags_bad_day(self):
        runs = []
        for d in range(10):
            for k in range(10):
                bad = d == 9 and k < 7 or (d < 9 and k == 0 and d % 3 == 0)
                r = run(f"t{k}", "failed" if bad else "success", 0)
                r["start_time"] = NOW - (10 - d) * DAY + k * 1000
                runs.append(r)
        cc = ff.control_chart(runs)
        self.assertEqual([p["day"] for p in cc["anomalies"]], [cc["points"][-1]["day"]])

    def test_forecast_shape_and_order(self):
        runs = [run("ok", "success", i) for i in range(10)] + [run("bad", "failed", i) for i in range(4)]
        fc = ff.forecast(runs, now_ms=NOW)
        self.assertEqual(fc["jobs"][0]["name"], "Azure SQL - bad")
        self.assertEqual(fc["summary"]["jobs"], 2)
        self.assertIn("points", fc["control_chart"])

    def test_plan_parsing_falls_back_to_riskiest(self):
        jobs = [{"job": "A", "name": "A", "last_failed_run_id": 5, "level": "high"},
                {"job": "B", "name": "B", "last_failed_run_id": None, "level": "high"},
                {"job": "C", "name": "C", "last_failed_run_id": 7, "level": "medium"}]
        self.assertEqual(ff.parse_plan('{"investigate": ["C", "B", "zzz"]}', jobs), ["C", "A"])
        self.assertEqual(ff.parse_plan("not json", jobs), ["A", "C"])


USER = {"email": "u@example.invalid", "role": "Admin", "display_name": "U"}


class FakeClient:
    host = "https://h"

    last_call: dict = {}

    def list_runs(self, days=7, limit=150, job_id=None, start_ms=None, end_ms=None):
        FakeClient.last_call = {"days": days, "start_ms": start_ms, "end_ms": end_ms, "limit": limit}

        def raw(i, rs):
            return {"run_id": i, "job_id": 1, "run_name": "Migration Studio - Azure SQL - x.T",
                    "state": {"life_cycle_state": "TERMINATED", "result_state": rs},
                    "start_time": NOW - i * DAY, "end_time": NOW - i * DAY + 60000}
        return [raw(i, "FAILED" if i < 3 else "SUCCESS") for i in range(1, 10)]

    def diagnose(self, run_id):
        return {"run": {"run_id": run_id}, "tasks": [{"task_key": "extract", "status": "failed", "error": "boom"}],
                "root_cause": {"category": "X", "title": "Boom"}, "pattern": {}, "hints": []}


@patch("routes.auth.get_current_user", return_value=USER)
@patch("routes.healer._jd_client", return_value=FakeClient())
class TestRoutes(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import app as flask_app
        cls.client = flask_app.app.test_client()

    def setUp(self):
        import routes.healer as h
        h._FC_CACHE.clear()

    def test_forecast(self, *_):
        d = self.client.get("/api/v1/healer/forecast?days=30&fresh=1").get_json()
        self.assertTrue(d["success"], d)
        self.assertGreaterEqual(d["jobs"][0]["risk"], 50)
        self.assertNotEqual(d["jobs"][0]["level"], "low")

    def test_forecast_custom_range(self, *_):
        a, b = NOW - 20 * DAY, NOW
        d = self.client.get(f"/api/v1/healer/forecast?start_ms={a}&end_ms={b}").get_json()
        self.assertTrue(d["success"], d)
        self.assertEqual((FakeClient.last_call["start_ms"], FakeClient.last_call["end_ms"]), (a, b))
        self.assertEqual(d["range"], {"start_ms": a, "end_ms": b})
        self.assertEqual(d["days"], 20)
        bad = self.client.get(f"/api/v1/healer/forecast?start_ms={b}&end_ms={a}")
        self.assertEqual(bad.status_code, 400)
        self.assertIn("before the start", bad.get_json()["error"])
        self.assertEqual(self.client.get(f"/api/v1/healer/forecast?start_ms={a}").status_code, 400)

    def test_agent_plans_investigates_and_briefs(self, *_):
        import model_gateway as mg
        outs = [{"text": '{"investigate":["Migration Studio - Azure SQL - x.T"]}', "endpoint": "databricks-claude-opus-5-5",
                 "note": "", "usage": {"total_tokens": 10}},
                {"text": "## Outlook\nOne job will fail.", "endpoint": "databricks-claude-opus-5-5", "note": "",
                 "usage": {"total_tokens": 20}}]
        with patch.object(mg, "chat_models", return_value=[{"name": "databricks-claude-opus-5-5"}]), \
                patch.object(mg, "invoke", side_effect=outs) as inv:
            d = self.client.post("/api/v1/healer/forecast/ai-agent", json={}).get_json()
        self.assertTrue(d["success"], d)
        self.assertEqual(d["tokens"], 30)
        self.assertEqual([s["step"] for s in d["steps"]], ["plan", "investigate", "brief"])
        self.assertIn("Boom", inv.call_args_list[1][0][1]["messages"][1]["content"])


if __name__ == "__main__":
    unittest.main()
