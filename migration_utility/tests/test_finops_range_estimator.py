"""FinOps: custom date ranges, period-honouring Refresh / Genie, AI usage cost,
workload estimator and ROI (finops.py pure logic + routes/finops.py with the
warehouse and model calls faked)."""

import datetime as dt
import json
import os
import sys
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import ai_usage
import finops as fo

RUN_ROWS = [
    {"d": "2026-03-02", "stage": "extract", "full_table": "dbo.Orders", "status": "success", "runs": "2", "secs": "3600"},
    {"d": "2026-03-05", "stage": "dlt_bronze_silver", "full_table": "dbo.Orders", "status": "failed", "runs": "1", "secs": "1800"},
]
CAL_ROWS = [
    # stage, load_type, status, runs, tables, secs, rows_processed, p25, p75
    {"stage": "extract", "load_type": "full", "status": "success", "runs": "10", "tables": "5", "secs": "3000",
     "rows_processed": "1000000", "p25": "200", "p75": "400"},
    {"stage": "dlt_bronze_silver", "load_type": "full", "status": "success", "runs": "10", "tables": "5", "secs": "6000",
     "rows_processed": "0", "p25": "500", "p75": "800"},
    {"stage": "extract", "load_type": "full", "status": "failed", "runs": "2", "tables": "1", "secs": "1000",
     "rows_processed": "0", "p25": "400", "p75": "600"},
]
AI_ROWS = [
    {"feature": "ai_convert", "model": "databricks-claude-sonnet-5", "calls": "4", "prompt_tokens": "40000", "completion_tokens": "20000"},
    {"feature": "genie_chat", "model": "databricks-claude-sonnet-5", "calls": "10", "prompt_tokens": "20000", "completion_tokens": "5000"},
]


class TestPeriods(unittest.TestCase):
    def test_presets_and_custom(self):
        self.assertEqual(fo.parse_period({"days": "30"})["label"], "last 30 days")
        self.assertEqual(fo.parse_period({})["label"], "all time (migration to date)")
        p = fo.parse_period({"start": "2026-03-31", "end": "2026-03-01", "days": "7"})   # custom wins, dates swapped
        self.assertEqual((p["kind"], p["start"], p["end"], p["days"]), ("custom", "2026-03-01", "2026-03-31", 0))
        self.assertEqual(p["label"], "2026-03-01 to 2026-03-31")

    def test_invalid_custom_range_raises_instead_of_falling_back(self):
        for bad in ({"start": "2026-03-01"}, {"start": "incomplete", "end": "incomplete"},
                    {"start": "2026-02-30", "end": "2026-03-01"}, {"start": "2000-01-01", "end": "2026-01-01"}):
            with self.assertRaises(ValueError, msg=bad):
                fo.parse_period(bad)

    def test_sql_filters_follow_the_period(self):
        p = fo.parse_period({"start": "2026-03-01", "end": "2026-03-31"})
        self.assertIn("to_date(started_at) BETWEEN DATE'2026-03-01' AND DATE'2026-03-31'", fo.run_history_sql("c", "s", p))
        self.assertIn("u.usage_date BETWEEN DATE'2026-03-01' AND DATE'2026-03-31'", fo.billing_sql("1", p))
        self.assertIn("to_date(ts) BETWEEN DATE'2026-03-01'", fo.ai_usage_sql("c", "s", p))
        self.assertIn("INTERVAL 90 DAYS", fo.run_history_sql("c", "s", fo.parse_period({"days": 90})))
        self.assertNotIn("WHERE", fo.ai_usage_sql("c", "s", 0))
        self.assertNotEqual(fo.period_key(p), fo.period_key(fo.parse_period({"days": 30})))

    def test_span_days(self):
        today = dt.date(2026, 12, 11)
        self.assertEqual(fo.span_days(fo.parse_period({"start": "2026-03-01", "end": "2026-03-31"}), today=today), 31)
        self.assertEqual(fo.span_days(fo.parse_period({"start": "2026-12-01", "end": "2027-01-31"}), today=today), 11)
        self.assertEqual(fo.span_days(fo.parse_period({"days": 90}), today=today), 90)
        self.assertEqual(fo.span_days(fo.parse_period({}), ["2026-12-02", "2026-12-10"], today=today), 10)

    def test_summary_for_custom_range(self):
        p = fo.parse_period({"start": "2026-03-01", "end": "2026-03-10"})
        s = fo.summarize_runs(RUN_ROWS, {"dbu_price": 0.5, "dbus_per_hour": 2}, p)   # $1/hour
        self.assertEqual((s["period_label"], s["period_days"], s["totals"]["cost"]), ("2026-03-01 to 2026-03-10", 0, 1.5))
        self.assertEqual(s["forecast"]["basis_days"], 10)
        self.assertEqual(s["forecast"]["next_30d"], 4.5)                       # $1.50 / 10 days x 30
        self.assertEqual(s["forecast"]["last_active"], "2026-03-05")
        self.assertTrue(any("last activity 2026-03-05" in r for r in s["recommendations"]))
        ctx = fo.chat_context(s)
        self.assertIn("selected period=2026-03-01 to 2026-03-10", ctx)
        self.assertIn("SELECTED PERIOD: 2026-03-01 to 2026-03-10", fo.period_instruction(s))
        self.assertIn("2026-03-01 to 2026-03-10", fo.fallback_answer("cost?", s))


class TestAiCost(unittest.TestCase):
    def test_tokens_times_price(self):
        ai = fo.summarize_ai(AI_ROWS, {"ai_in_price": 3, "ai_out_price": 15}, "c.s.wf_ai_usage_log")
        # in 60k x $3/1M = 0.18 ; out 25k x $15/1M = 0.375
        self.assertEqual((ai["measured"], ai["calls"]), (True, 14))
        self.assertAlmostEqual(ai["cost"], 0.555, delta=0.006)
        self.assertEqual(ai["by_feature"][0]["name"], "AI SQL → PySpark conversion")
        empty = fo.summarize_ai([], {}, "x")
        self.assertEqual((empty["measured"], empty["source"], empty["cost"]), (False, None, 0))

    def test_meter_records_in_memory_and_builds_safe_sql(self):
        ai_usage.reset_for_tests()
        ai_usage.record("ai_convert", "ep-1", {"prompt_tokens": 100, "completion_tokens": 50})
        ai_usage.record("genie_chat", "ep-1", {"usage": {"input_tokens": 7, "output_tokens": 3}})
        ai_usage.record("nonsense", "ep'; DROP TABLE x", None)
        rows = {(r["feature"], r["model"]): r for r in ai_usage.in_memory()["rows"]}
        self.assertEqual(rows[("ai_convert", "ep-1")]["prompt_tokens"], 100)
        self.assertEqual(rows[("genie_chat", "ep-1")]["completion_tokens"], 3)
        self.assertIn(("other", "ep DROP TABLE x"), rows)
        sql = ai_usage.insert_sql("c", "s", [{"ts": "2026-12-11 10:00:00", "feature": "ai_convert", "model": "a'b", "p": 1, "c": 2}])
        self.assertIn("VALUES (TIMESTAMP'2026-12-11 10:00:00', 'ai_convert', 'ab', 1, 2)", sql)
        self.assertEqual(ai_usage._pending, [])        # persistence disabled in tests (conftest)
        ai_usage.reset_for_tests()


class TestEstimator(unittest.TestCase):
    def setUp(self):
        self.cal = fo.build_calibration(CAL_ROWS, AI_ROWS)
        self.a = {"dbu_price": 0.5, "dbus_per_hour": 2, "ai_in_price": 3, "ai_out_price": 15}

    def test_calibration_from_history(self):
        c = self.cal
        self.assertTrue(c["measured"])
        self.assertEqual(c["successful_runs"], 20)
        # mean 300 s + 600 s = 0.25 h ; p25 200+500 s ; p75 400+800 s
        self.assertEqual(c["table_hours"]["full"], {"low": round(700 / 3600, 4), "expected": 0.25, "high": round(1200 / 3600, 4)})
        self.assertEqual(c["failed_share"], 0.1)                                # 1000 / (9000 + 1000)
        self.assertEqual(c["rows_per_hour"], 1200000)
        self.assertEqual(c["ai_tokens"]["ai_convert"], {"calls": 4, "in": 10000, "out": 5000})

    def test_defaults_without_history(self):
        c = fo.build_calibration([])
        self.assertFalse(c["measured"])
        self.assertEqual(c["table_hours"]["full"], fo.DEFAULT_TABLE_HOURS)
        e = fo.estimate_workload({"tables": 10, "gb": 50}, c, self.a)
        self.assertFalse(e["calibrated_from_history"])
        self.assertEqual(e["basis"][0]["source"], "assumed")

    def test_expected_band_math(self):
        e = fo.estimate_workload({"tables": 20, "gb": 200, "sql_objects": 10, "questions": 100, "gb_per_hour": 25,
                                  "concurrency": 4}, self.cal, self.a)
        x = e["range"]["expected"]
        # (20 x 0.25 h + 200 GB / 25 GB/h) x (1 + 0.1/0.9) = 13 x 1.1111
        self.assertAlmostEqual(x["compute_hours"], round(13 * (1 + 0.1 / 0.9), 2), places=2)
        self.assertEqual(x["elapsed_hours"], round(x["compute_hours"] / 4, 2))
        self.assertAlmostEqual(x["compute_cost"], round(x["compute_hours"] * 2 * 0.5, 2), places=1)
        # measured tokens: 10 objects x (10k in / 5k out) + 100 questions x (2k in / 500 out)
        self.assertAlmostEqual(x["ai_cost"], round((300000 * 3 + 100000 * 15) / 1e6, 2), places=2)
        self.assertLessEqual(e["range"]["low"]["total_cost"], x["total_cost"])
        self.assertLessEqual(x["total_cost"], e["range"]["high"]["total_cost"])
        sources = {b["name"]: b["source"] for b in e["basis"]}
        self.assertEqual(sources["Per-table run overhead (full load)"], "measured")
        self.assertEqual(sources["Throughput"], "assumed")
        self.assertEqual(sources["DBU rate"], "assumed")
        self.assertEqual(sources["Tokens per SQL object (convert)"], "measured")

    def test_per_table_volume_source_and_incremental(self):
        base = {"tables": 10, "gb": 5, "gb_mode": "per_table"}
        full = fo.estimate_workload(base, self.cal, self.a)
        self.assertEqual(full["inputs"]["total_gb"], 50)
        api = fo.estimate_workload(dict(base, source="saas_api"), self.cal, self.a)
        self.assertGreater(api["range"]["expected"]["compute_hours"], full["range"]["expected"]["compute_hours"])
        inc = fo.estimate_workload(dict(base, load_type="incremental", incremental_runs=30, change_pct=5), self.cal, self.a)
        self.assertGreater(inc["range"]["expected"]["compute_hours"], full["range"]["expected"]["compute_hours"])
        self.assertTrue(any(b["name"] == "Incremental runs" for b in inc["basis"]))
        bad = fo.clean_estimator_inputs({"tables": "-4", "source": "mainframe", "load_type": "weird", "change_pct": "900"})
        self.assertEqual((bad["tables"], bad["source"], bad["load_type"], bad["change_pct"]), (10, "database", "full", 5.0))

    def test_scenarios_and_roi(self):
        e = fo.estimate_workload({"tables": 20, "gb": 200, "sql_objects": 10}, self.cal, self.a)
        self.assertEqual([(s["tables"], s["total_gb"], s["sql_objects"]) for s in e["scenarios"]],
                         [(10, 50.0, 5), (20, 200.0, 10), (100, 1024.0, 50)])
        self.assertTrue(all(s["low"] <= s["expected"] <= s["high"] for s in e["scenarios"]))
        r = e["roi"]
        x = e["range"]["expected"]
        self.assertEqual(r["manual_hours"], 20 * 6 + 10 * 4)
        self.assertEqual(r["studio_hours"], 20 * 1 + 10 * 1.5)
        self.assertAlmostEqual(r["manual_cost"], 160 * 90 + x["compute_cost"], places=1)
        self.assertAlmostEqual(r["studio_cost"], 35 * 90 + x["compute_cost"] + x["ai_cost"], places=1)
        self.assertAlmostEqual(r["savings"], r["manual_cost"] - r["studio_cost"], places=1)
        # editable assumptions can make it negative; it is reported, not hidden
        neg = fo.estimate_workload({"tables": 5, "manual_hours_per_table": 0.1, "studio_hours_per_table": 2,
                                    "sql_objects": 0}, self.cal, self.a)["roi"]
        self.assertLess(neg["savings"], 0)


USER = {"email": "a@t.com", "role": "Admin", "display_name": "A"}
CFG = {"databricks_host": "https://adb-1.2.azuredatabricks.net", "metadata_catalog": "cat", "metadata_schema": "sch"}


class FakeUC:
    def __init__(self, *a):
        pass

    def list_warehouses(self):
        return {"warehouses": [{"id": "wh1", "state": "RUNNING"}]}


@patch("routes.auth.get_current_user", return_value=USER)
@patch("routes.finops.get_config", return_value=CFG)
@patch("routes.finops.get_databricks_token", return_value="tok")
@patch("routes.finops.UnityCatalogExecutor", FakeUC)
@patch("routes.finops._migration_pipelines", return_value={})
class TestRangeRoutes(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import app as flask_app
        cls.client = flask_app.app.test_client()

    def setUp(self):
        import routes.finops as rf
        rf._CACHE.clear()
        self.sql = []

    def _fake(self, sql_list):
        def run(uc, sql, wh_id):
            sql_list.append(sql)
            if "system.billing" in sql:
                raise RuntimeError("INSUFFICIENT_PERMISSIONS")
            if "wf_ai_usage_log" in sql:
                return AI_ROWS
            if "percentile_approx" in sql:
                return CAL_ROWS
            return RUN_ROWS
        return run

    def test_custom_range_drives_the_queries(self, *_):
        with patch("routes.finops._rows", side_effect=self._fake(self.sql)):
            r = self.client.get("/api/v1/finops/summary?start=2026-03-01&end=2026-03-10")
        d = r.get_json()
        self.assertEqual(r.headers.get("Cache-Control"), "no-store")
        self.assertEqual((d["success"], d["period_label"], d["mode"]), (True, "2026-03-01 to 2026-03-10", "estimate"))
        self.assertEqual(d["totals"]["cost"], 2.7)                          # 1.5 h x 4 DBU/h x $0.45
        self.assertTrue(d["ai"]["measured"])
        hist = [s for s in self.sql if "wf_run_history" in s and "rows_n" not in s and "unix_timestamp" not in s][0]
        self.assertIn("BETWEEN DATE'2026-03-01' AND DATE'2026-03-10'", hist)

    def test_invalid_range_is_rejected(self, *_):
        r = self.client.get("/api/v1/finops/summary?start=2026-03-01")
        self.assertEqual(r.status_code, 400)
        self.assertFalse(r.get_json()["success"])

    def test_each_period_is_cached_separately(self, *_):
        with patch("routes.finops._rows", side_effect=self._fake(self.sql)):
            a = self.client.get("/api/v1/finops/summary?days=30").get_json()
            b = self.client.get("/api/v1/finops/summary?days=365").get_json()
            c = self.client.get("/api/v1/finops/summary?days=30").get_json()
        self.assertEqual((a["period_label"], b["period_label"], c["period_label"]), ("last 30 days", "last 365 days", "last 30 days"))
        self.assertEqual(len([s for s in self.sql if "wf_run_history" in s and "rows_n" not in s and "unix_timestamp" not in s]), 2)    # third call was a cache hit

    def test_fresh_token_bypasses_an_older_cache_entry(self, *_):
        import routes.finops as rf
        with patch("routes.finops._rows", side_effect=self._fake(self.sql)):
            d = self.client.get("/api/v1/finops/summary?days=30").get_json()
            key = next(k for k in rf._CACHE if k[0] == "summary")
            rf._CACHE[key] = (rf._CACHE[key][0] - 60, rf._CACHE[key][1])      # entry from another worker, 1 min old
            self.client.get(f"/api/v1/finops/summary?days=30&fresh={d['cached_at'] - 30}")
            self.client.get("/api/v1/finops/summary?days=30&refresh=1")
        self.assertEqual(len([s for s in self.sql if "wf_run_history" in s and "rows_n" not in s and "unix_timestamp" not in s]), 3)

    def test_genie_ask_uses_the_range_sent_with_the_question(self, *_):
        captured = {}

        def chat(payload, model, **kw):
            captured.update(payload=payload, feature=kw.get("feature"))
            return "ok", None
        with patch("routes.finops._rows", side_effect=self._fake(self.sql)), \
                patch("ai_converter._invoke_chat", side_effect=chat):
            first = self.client.post("/api/v1/finops/ask", content_type="application/json", data=json.dumps(
                {"question": "What did the migration cost?", "days": 7})).get_json()
            d = self.client.post("/api/v1/finops/ask", content_type="application/json", data=json.dumps(
                {"question": "What did the migration cost?", "start": "2026-03-01", "end": "2026-03-10",
                 "messages": [{"role": "assistant", "content": "Last 7 days: $9.99"}]})).get_json()
        self.assertEqual(first["period_label"], "last 7 days")
        self.assertEqual(d["period_label"], "2026-03-01 to 2026-03-10")
        msgs = captured["payload"]["messages"]
        self.assertIn("SELECTED PERIOD: 2026-03-01 to 2026-03-10", msgs[0]["content"])
        self.assertIn("do not reuse their figures", msgs[0]["content"])
        self.assertTrue(msgs[-1]["content"].startswith("[Selected period: 2026-03-01 to 2026-03-10]"))
        self.assertEqual(captured["feature"], "finops_chat")

    def test_genie_ask_with_incomplete_custom_range(self, *_):
        d = self.client.post("/api/v1/finops/ask", content_type="application/json", data=json.dumps(
            {"question": "migration cost?", "start": "incomplete", "end": "incomplete"})).get_json()
        self.assertTrue(d["handled"])
        self.assertIn("invalid", d["answer"])

    def test_estimate_endpoint(self, *_):
        with patch("routes.finops._rows", side_effect=self._fake(self.sql)):
            r = self.client.post("/api/v1/finops/estimate", content_type="application/json",
                                 data=json.dumps({"tables": 20, "gb": 200, "load_type": "incremental"}))
        d = r.get_json()
        self.assertTrue(d["success"])
        self.assertTrue(d["calibrated_from_history"])
        self.assertEqual(d["inputs"]["load_type"], "incremental")
        self.assertEqual(len(d["scenarios"]), 3)
        self.assertIn("roi", d)
        self.assertEqual(r.headers.get("Cache-Control"), "no-store")

    def test_estimate_works_without_a_warehouse(self, *_):
        with patch("routes.finops._warehouse", return_value=None):
            d = self.client.post("/api/v1/finops/estimate", content_type="application/json",
                                 data=json.dumps({"tables": 10, "gb": 50})).get_json()
        self.assertTrue(d["success"])
        self.assertFalse(d["calibrated_from_history"])
        self.assertIn("No SQL warehouse", d["calibration"]["error"])


if __name__ == "__main__":
    unittest.main()
