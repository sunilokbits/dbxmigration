"""FinOps: finops.py (pure) + routes/finops.py (warehouse / model calls faked)."""

import datetime as dt
import json
import os
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import finops as fo

TODAY = dt.date.today()
D0, D1 = (TODAY - dt.timedelta(days=1)).isoformat(), (TODAY - dt.timedelta(days=20)).isoformat()

RUN_ROWS = [
    {"d": D0, "stage": "extract", "full_table": "dbo.Orders", "status": "success", "runs": "4", "secs": "7200"},
    {"d": D0, "stage": "dlt_bronze_silver", "full_table": "dbo.Orders", "status": "failed", "runs": "2", "secs": "3600"},
    {"d": D1, "stage": "extract", "full_table": "dbo.Customers", "status": "success", "runs": "1", "secs": "1800"},
    {"d": D1, "stage": "extract", "full_table": "dbo.Items", "status": "running", "runs": "1", "secs": None},
]

BILL_ROWS = [
    {"d": D0, "product": "JOBS", "workload": "Migration Studio - SQL Server - dbo.Orders", "dbus": "10", "cost": "5.0"},
    {"d": D0, "product": "DLT", "workload": "p-1111-2222", "dbus": "4", "cost": "3.0"},
    {"d": D1, "product": "JOBS", "workload": "Migration Studio - SQL Server - dbo.Customers", "dbus": "2", "cost": "1.0"},
]


class TestFinopsPure(unittest.TestCase):
    def test_cost_question_detection(self):
        for q in ("How much did the migration cost?", "Which tables burn the most DBUs", "migration spend last week",
                  "any savings ideas?", "is $5 a lot"):
            self.assertTrue(fo.is_cost_question(q), q)
        for q in ("how many tables failed", "show me the schema of orders", "what is costume"):
            self.assertFalse(fo.is_cost_question(q), q)

    def test_estimate_summary(self):
        s = fo.summarize_runs(RUN_ROWS, {"dbu_price": 0.5, "dbus_per_hour": 2}, 30)   # $1/hour
        t = s["totals"]
        self.assertEqual(s["mode"], "estimate")
        self.assertEqual((t["compute_hours"], t["cost"], t["dbus"], t["runs"]), (3.5, 3.5, 7.0, 8))
        self.assertEqual((t["failed_runs"], t["failed_cost"], t["stuck_runs"], t["tables"]), (2, 1.0, 1, 3))
        self.assertEqual(s["by_table"][0]["name"], "dbo.Orders")
        self.assertEqual(s["by_table"][0]["cost"], 3.0)
        self.assertEqual({c["name"] for c in s["by_category"]}, {"Source extract", "SDP Bronze & Silver"})
        self.assertEqual(s["forecast"]["last_7d"], 3.0)
        self.assertTrue(any("failed runs" in r for r in s["recommendations"]))
        self.assertTrue(any("system.billing" in r for r in s["recommendations"]))

    def test_assumptions_are_clamped(self):
        self.assertEqual(fo.clean_assumptions({"dbu_price": "-1", "dbus_per_hour": "abc"}),
                         dict(fo.DEFAULT_ASSUMPTIONS, **fo.DEFAULT_AI_PRICES))
        self.assertEqual(fo.clean_assumptions({"dbu_price": "0.7"})["dbu_price"], 0.7)

    def test_billing_summary_maps_pipelines_to_tables(self):
        s = fo.summarize_billing(BILL_ROWS, 30, {"p-1111-2222": "Migration Studio - SQL Server - dbo.Orders (Bronze & Silver)"})
        self.assertEqual(s["mode"], "actual")
        self.assertEqual(s["totals"]["cost"], 9.0)
        self.assertEqual(s["by_table"][0], {"name": "dbo.Orders", "dbus": 14.0, "cost": 8.0})
        self.assertEqual({c["name"] for c in s["by_category"]}, {"Jobs compute", "SDP pipelines"})

    def test_sql_builders(self):
        sql = fo.billing_sql("7405613585789005", 30, ["abcd1234-0000", "x'; DROP"])
        self.assertIn("u.workspace_id = '7405613585789005'", sql)
        self.assertIn("LIKE 'Migration Studio%'", sql)
        self.assertIn("'abcd1234-0000'", sql)
        self.assertNotIn("DROP", sql)
        self.assertIn("INTERVAL 7 DAYS", fo.run_history_sql("cat", "sch", 7))
        self.assertNotIn("WHERE", fo.run_history_sql("cat", "sch", 0))
        with self.assertRaises(ValueError):
            fo.run_history_sql("c`; x", "s", 7)
        self.assertEqual(fo.workspace_id_from_host("https://adb-123.4.azuredatabricks.net"), "123")
        self.assertEqual(fo.clamp_days("13"), 0)

    def test_chat_context_and_fallback(self):
        s = fo.summarize_runs(RUN_ROWS, {}, 30)
        ctx = fo.chat_context(s)
        self.assertIn("mode=ESTIMATE", ctx)
        self.assertIn("dbo.Orders", ctx)
        self.assertIn("Migration cost:", fo.fallback_answer("cost?", s))

    def test_empty_period(self):
        s = fo.summarize_runs([], {}, 7)
        self.assertEqual(s["totals"]["cost"], 0)
        self.assertEqual(s["recommendations"], ["No migration compute recorded in this period."])


USER = {"email": "a@t.com", "role": "Admin", "display_name": "A"}
CFG = {"databricks_host": "https://adb-1.2.azuredatabricks.net", "metadata_catalog": "cat", "metadata_schema": "sch"}


class FakeUC:
    def __init__(self, *a):
        pass

    def list_warehouses(self):
        return {"warehouses": [{"id": "wh1", "state": "RUNNING"}]}


def fake_rows(billing_ok):
    def run(uc, sql, wh_id):
        if "system.billing" in sql:
            if not billing_ok:
                raise RuntimeError("INSUFFICIENT_PERMISSIONS: USE SCHEMA on Schema 'system.billing'")
            return BILL_ROWS
        return RUN_ROWS
    return run


@patch("routes.auth.get_current_user", return_value=USER)
@patch("routes.finops.get_config", return_value=CFG)
@patch("routes.finops.get_databricks_token", return_value="tok")
@patch("routes.finops.UnityCatalogExecutor", FakeUC)
@patch("routes.finops._migration_pipelines", return_value={})
class TestFinopsRoutes(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import app as flask_app
        cls.client = flask_app.app.test_client()

    def setUp(self):
        import routes.finops as rf
        rf._CACHE.clear()

    def test_summary_falls_back_to_estimate(self, *_):
        with patch("routes.finops._rows", side_effect=fake_rows(False)):
            d = self.client.get("/api/v1/finops/summary?days=30").get_json()
        self.assertTrue(d["success"])
        self.assertEqual(d["mode"], "estimate")
        self.assertFalse(d["billing_access"]["available"])
        self.assertIn("GRANT SELECT ON TABLE system.billing.usage", d["billing_access"]["grant_sql"])
        self.assertEqual(d["source"], "cat.sch.wf_run_history")

    def test_summary_uses_billing_when_readable(self, *_):
        with patch("routes.finops._rows", side_effect=fake_rows(True)):
            d = self.client.get("/api/v1/finops/summary?days=30").get_json()
        self.assertEqual((d["mode"], d["totals"]["cost"]), ("actual", 9.0))

    def test_summary_forced_estimate(self, *_):
        with patch("routes.finops._rows", side_effect=fake_rows(True)):
            d = self.client.get("/api/v1/finops/summary?days=30&mode=estimate").get_json()
        self.assertEqual(d["mode"], "estimate")

    def _ask(self, body):
        return self.client.post("/api/v1/finops/ask", data=json.dumps(body), content_type="application/json").get_json()

    def test_ask_ignores_non_cost_questions(self, *_):
        self.assertEqual(self._ask({"question": "how many tables failed?"}), {"success": True, "handled": False})

    def test_ask_answers_with_scoped_context(self, *_):
        captured = {}

        def chat(payload, model, **kw):
            captured.update(payload=payload, model=model)
            return "Migration cost $3.50", None
        with patch("routes.finops._rows", side_effect=fake_rows(False)), patch("ai_converter._invoke_chat", side_effect=chat):
            d = self._ask({"question": "What did the migration cost?", "endpoint": "my-ep",
                           "messages": [{"role": "user", "content": "hi"}, {"role": "system", "content": "x"}]})
        self.assertEqual((d["handled"], d["answer"], d["mode"], d["model"]), (True, "Migration cost $3.50", "estimate", "my-ep"))
        msgs = captured["payload"]["messages"]
        self.assertIn("ONLY about this migration", msgs[0]["content"])
        self.assertIn("FINOPS DATA", msgs[0]["content"])
        self.assertEqual([m["role"] for m in msgs], ["system", "user", "user"])   # injected system msg dropped

    def test_ask_falls_back_when_model_fails(self, *_):
        with patch("routes.finops._rows", side_effect=fake_rows(False)), \
                patch("ai_converter._invoke_chat", side_effect=RuntimeError("endpoint down")):
            d = self._ask({"question": "migration spend?"})
        self.assertTrue(d["handled"])
        self.assertIsNone(d["model"])
        self.assertIn("Migration cost:", d["answer"])


if __name__ == "__main__":
    unittest.main()


@patch("routes.auth.get_current_user", return_value=USER)
@patch("routes.finops.get_config", return_value=CFG)
@patch("routes.finops.get_databricks_token", return_value="tok")
@patch("routes.finops.UnityCatalogExecutor", FakeUC)
@patch("routes.finops._migration_pipelines", return_value={})
class TestFinopsExportRoute(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import app as flask_app
        cls.client = flask_app.app.test_client()

    def setUp(self):
        import routes.finops as rf
        rf._CACHE.clear()

    def test_export_returns_xlsx(self, *_):
        import io
        from openpyxl import load_workbook
        with patch("routes.finops._rows", side_effect=fake_rows(False)):
            r = self.client.get("/api/v1/finops/export.xlsx?days=30")
        self.assertEqual(r.status_code, 200)
        self.assertIn("attachment", r.headers.get("Content-Disposition", ""))
        self.assertIn(".xlsx", r.headers.get("Content-Disposition", ""))
        wb = load_workbook(io.BytesIO(r.data))
        self.assertIn("Tables", wb.sheetnames)
