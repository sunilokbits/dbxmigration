"""Deploy page: validation results → Excel export.  Job Manager: latest-first
ordering, run-activity chart data, and the page wiring for both."""

import os
import re
import sys
import unittest
from io import BytesIO
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from openpyxl import load_workbook

import validation_export as vx

_HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _read(rel):
    with open(os.path.join(_HERE, rel), encoding="utf-8") as f:
        return f.read()


RESULTS = [
    {"name": "dbo.vEmployeeDailyHours", "object_type": "view", "status": "pass", "read_only": True,
     "checks": [{"id": "syntax", "label": "Syntax", "status": "pass", "detail": "Parses"},
                {"id": "tables", "label": "Tables", "status": "pass", "detail": "3 tables", "items": ["a", "b"]}],
     "logic": [{"dimension": "Joins", "status": "pass", "source": "5 inner", "target": "5 inner", "detail": ""}],
     "exec": {"status": "pass", "run_url": "https://x/run/1",
              "checks": [{"label": "Row count", "status": "pass", "detail": "7 rows on both sides."}]},
     "ai": {"status": "pass", "summary": "Logic matches.", "issues": []}},
    {"name": "dbo.uspLoad", "object_type": "stored_procedure", "status": "warn", "read_only": False,
     "checks": [{"id": "x", "label": "Temp tables", "status": "warn", "detail": "=HYPERLINK(\"http://evil\")"}],
     "ai": {"status": "fail", "summary": "Missing filter", "issues": [{"severity": "fail", "issue": "WHERE dropped", "fix": "Add it"}]}},
]


class TestValidationWorkbook(unittest.TestCase):
    def _wb(self, results=RESULTS, meta=None):
        return load_workbook(BytesIO(vx.build_workbook(results, meta or {"validated_at": "2026-12-11 16:10:00",
                                                                           "catalog": "silver", "schema": "hr"})))

    def test_sheets_and_summary_rows(self):
        wb = self._wb()
        self.assertEqual(wb.sheetnames, ["Summary", "Checks", "Logic", "Run & compare"])
        ws = wb["Summary"]
        values = [[c.value for c in row] for row in ws.iter_rows()]
        flat = [v for row in values for v in row if v is not None]
        self.assertIn("silver.hr", flat)
        self.assertIn("1 / 0 / 1", flat)  # pass / warn / fail
        names = [row[0] for row in values]
        self.assertIn("dbo.vEmployeeDailyHours", names)
        self.assertIn("dbo.uspLoad", names)

    def test_overall_uses_worst_layer(self):
        self.assertEqual(vx.overall_status(RESULTS[0]), "pass")
        self.assertEqual(vx.overall_status(RESULTS[1]), "fail")  # AI fail beats static warn
        self.assertEqual(vx.overall_status({"status": "pass", "exec": {"status": "warn"}}), "warn")

    def test_checks_sheet_has_every_layer(self):
        ws = self._wb()["Checks"]
        layers = {(r[0].value, r[1].value) for r in ws.iter_rows(min_row=2)}
        self.assertIn(("dbo.vEmployeeDailyHours", "Static"), layers)
        self.assertIn(("dbo.vEmployeeDailyHours", "Run & compare"), layers)
        self.assertIn(("dbo.uspLoad", "AI review"), layers)
        self.assertEqual(ws.max_row, 1 + 2 + 1 + 1 + 1)

    def test_formula_injection_is_neutralised(self):
        ws = self._wb()["Checks"]
        details = [r[4].value for r in ws.iter_rows(min_row=2)]
        bad = [d for d in details if isinstance(d, str) and d.startswith("=")]
        self.assertEqual(bad, [])
        self.assertIn("'=HYPERLINK(\"http://evil\")", details)
        self.assertEqual(vx.safe_cell("-1+2"), "'-1+2")
        self.assertEqual(vx.safe_cell(5), 5)
        self.assertEqual(vx.safe_cell(None), "")
        self.assertEqual(len(vx.safe_cell("x" * 40000)), 32000)

    def test_status_cells_are_coloured(self):
        ws = self._wb()["Logic"]
        cell = ws.cell(row=2, column=3)
        self.assertEqual(cell.value, "PASS")
        self.assertEqual(cell.fill.fgColor.rgb[-6:], "D1FAE5")

    def test_stale_note_and_empty_input(self):
        ws = self._wb(meta={"stale": True})["Summary"]
        self.assertTrue(any("re-validate" in str(c.value) for row in ws.iter_rows() for c in row))
        wb = load_workbook(BytesIO(vx.build_workbook([], {})))
        self.assertEqual(wb["Checks"].max_row, 1)


class TestValidationExportRoute(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import app as flask_app
        cls.app = flask_app.app
        cls.app.config["TESTING"] = True

    @patch("routes.auth.get_current_user", return_value={"email": "u@test.com", "role": "Admin", "display_name": "U"})
    def test_export_returns_xlsx(self, _u):
        resp = self.app.test_client().post("/api/v1/notebooks/validate/export",
                                           json={"results": RESULTS, "validated_at": "2026-12-11", "catalog": "silver", "schema": "hr"})
        self.assertEqual(resp.status_code, 200)
        self.assertIn("spreadsheetml", resp.mimetype)
        self.assertRegex(resp.headers["Content-Disposition"], r'attachment; filename="notebook_validation_\d{8}_\d{4}\.xlsx"')
        wb = load_workbook(BytesIO(resp.data))
        self.assertIn("Summary", wb.sheetnames)

    @patch("routes.auth.get_current_user", return_value={"email": "u@test.com", "role": "Admin", "display_name": "U"})
    def test_export_without_results_is_400(self, _u):
        resp = self.app.test_client().post("/api/v1/notebooks/validate/export", json={"results": []})
        self.assertEqual(resp.status_code, 400)
        self.assertFalse(resp.get_json()["success"])

    @patch("routes.auth.get_current_user", return_value=None)
    def test_export_requires_login(self, _u):
        resp = self.app.test_client().post("/api/v1/notebooks/validate/export", json={"results": RESULTS})
        self.assertEqual(resp.status_code, 401)


class TestJobManagerOrdering(unittest.TestCase):
    def setUp(self):
        import workflow_manager as wfm
        self.wfm = wfm
        self._saved = (dict(wfm.JOB_REGISTRY), dict(wfm.JOB_RUNS))
        wfm.JOB_REGISTRY.clear()
        wfm.JOB_RUNS.clear()
        self.addCleanup(self._restore)

    def _restore(self):
        reg, runs = self._saved
        self.wfm.JOB_REGISTRY.clear(); self.wfm.JOB_REGISTRY.update(reg)
        self.wfm.JOB_RUNS.clear(); self.wfm.JOB_RUNS.update(runs)

    def _job(self, jid, created, last=None, group="g", stage="extract"):
        self.wfm.JOB_REGISTRY[jid] = {"job_id": jid, "job_name": jid, "group_id": group, "stage": stage,
                                      "status": "created", "created_at": created, "last_run_at": last}

    def test_list_jobs_latest_first(self):
        self._job("old", "2026-12-01T09:00:00")
        self._job("ran_today", "2026-11-20T09:00:00", last="2026-12-11T08:00:00")
        self._job("new", "2026-12-10T09:00:00")
        with patch.object(self.wfm, "_ensure_metadata_ready", return_value=False):
            ids = [j["job_id"] for j in self.wfm.list_jobs()["jobs"]]
        self.assertEqual(ids, ["ran_today", "new", "old"])

    def test_group_listing_keeps_stage_order(self):
        self._job("a", "2026-12-01T09:00:00")
        self._job("b", "2026-12-10T09:00:00")
        with patch.object(self.wfm, "_ensure_metadata_ready", return_value=False):
            ids = [j["job_id"] for j in self.wfm.list_jobs(group_id="g")["jobs"]]
        self.assertEqual(ids, ["a", "b"])

    def test_live_query_orders_by_recency(self):
        seen = []
        with patch.object(self.wfm, "_ensure_metadata_ready", return_value=True), \
             patch.object(self.wfm, "_exec_sql", side_effect=lambda sql, *a, **k: seen.append(sql) or {}), \
             patch.object(self.wfm, "_rows_from_exec", return_value=[]):
            self.wfm.list_jobs()
            self.wfm.list_jobs(group_id="g")
        self.assertIn("ORDER BY GREATEST(last_run_at, created_at) DESC NULLS LAST", seen[0])
        self.assertTrue(seen[1].rstrip().endswith("ORDER BY job_order"))

    def test_run_activity_memory_fallback(self):
        from datetime import datetime, timedelta, timezone
        today = datetime.now(timezone.utc).date()
        self.wfm.JOB_RUNS["r1"] = {"started_at": today.isoformat() + "T01:00:00", "status": "success"}
        self.wfm.JOB_RUNS["r2"] = {"started_at": today.isoformat() + "T02:00:00", "status": "failed"}
        self.wfm.JOB_RUNS["r3"] = {"started_at": (today - timedelta(days=3)).isoformat() + "T02:00:00", "status": "success"}
        self.wfm.JOB_RUNS["old"] = {"started_at": (today - timedelta(days=40)).isoformat(), "status": "success"}
        with patch.object(self.wfm, "_ensure_metadata_ready", return_value=False):
            d = self.wfm.run_activity(14)
        self.assertEqual(d["source"], "memory")
        self.assertEqual(len(d["days"]), 14)
        self.assertEqual(d["days"][-1], {"date": today.isoformat(), "success": 1, "failed": 1, "running": 0, "other": 0})
        self.assertEqual(sum(x["success"] for x in d["days"]), 2)

    def test_run_activity_reads_delta(self):
        from datetime import datetime, timezone
        today = datetime.now(timezone.utc).date().isoformat()
        with patch.object(self.wfm, "_ensure_metadata_ready", return_value=True), \
             patch.object(self.wfm, "_exec_sql", return_value={}), \
             patch.object(self.wfm, "_rows_from_exec", return_value=[{"d": today, "status": "success", "n": "4"},
                                                                    {"d": today, "status": "cancelled", "n": 1}]):
            d = self.wfm.run_activity(7)
        self.assertEqual(d["source"], "delta")
        self.assertEqual(d["days"][-1]["success"], 4)
        self.assertEqual(d["days"][-1]["other"], 1)


class TestPageWiring(unittest.TestCase):
    def test_validation_card_has_excel_button(self):
        html = _read("templates/index.html")
        self.assertIn('id="btnValExport" onclick="valExportExcel()"', html)
        js = _read("static/validate.js")
        self.assertIn("async function valExportExcel()", js)
        self.assertIn("/api/v1/notebooks/validate/export", js)

    def test_openpyxl_is_a_dependency(self):
        with open(os.path.join(os.path.dirname(_HERE), "requirements.txt"), encoding="utf-8") as f:
            self.assertRegex(f.read(), r"(?m)^openpyxl")

    def test_job_manager_markup_and_script(self):
        html = _read("templates/index.html")
        pane = html[html.index('<div id="pane-wf-jobs"'):html.index("REPORTS & ANALYTICS PANE")]
        for el in ("jmKpis", "jmDonut", "jmStages", "jmActivity", "wfJobList", "wfHistoryList", "jmSort"):
            self.assertIn(f'id="{el}"', pane)
        self.assertEqual(len(re.findall(r"<div\b", pane)), len(re.findall(r"</div>", pane)))
        js = _read("static/main.js")
        self.assertIn("/api/v1/workflow/runs/activity", js)
        self.assertIn("if(id==='wf-jobs') jmRefreshAll();", js)


if __name__ == "__main__":
    unittest.main()
