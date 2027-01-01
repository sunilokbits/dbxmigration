"""Excel downloads: Cost Optimisation tab and the generic page export
(Job Manager, Job Scheduler, Reports & Analytics, Migration Progress, System Health),
plus the Job Diagnostics custom range on the Jobs API."""
import datetime as dt
import io
import unittest
from unittest.mock import patch

from openpyxl import load_workbook

import cost_agents as ca
import xlsx_export

USER = {"email": "a@t.com", "role": "Admin", "display_name": "A"}


def _rows():
    today = dt.date.today()
    out = []
    for i in range(40):
        d = today - dt.timedelta(days=i)
        out.append({"d": d.isoformat(), "product": "SQL" if i % 2 else "JOBS", "sku": "PREMIUM_SQL",
                    "wtype": "warehouse", "wid": "w1", "wname": "Shared WH", "cost": 10.0 + (50 if i == 2 else 0),
                    "dbus": 20.0, "cluster_id": None})
    return out


def _optimisation():
    today = dt.date.today()
    o = ca.run_all(_rows(), [], [], {}, today, 0, None, None, None,
                   (today - dt.timedelta(days=29), today, "last 30 days"))
    o.update({"source": "test", "notes": ["a note"], "generated_at": "2027-01-01T00:00:00Z", "dbu_price": 0.45})
    return o


class TestWorkbook(unittest.TestCase):
    def test_sheets_names_money_and_formula_safety(self):
        data = xlsx_export.build_workbook([
            {"name": "Jobs: [all]", "headers": ["Name", "Cost ($)"], "rows": [["=HYPERLINK(1)", 1.5], ["b", 2]],
             "money": ["Cost ($)"]},
            {"name": "Jobs: [all]", "headers": [], "rows": [[1, 2, 3]]},
        ])
        wb = load_workbook(io.BytesIO(data))
        self.assertEqual(len(wb.sheetnames), 2)
        self.assertNotIn(":", wb.sheetnames[0])
        self.assertNotEqual(wb.sheetnames[0], wb.sheetnames[1])
        ws = wb[wb.sheetnames[0]]
        self.assertEqual(ws["A2"].value, "'=HYPERLINK(1)")        # never a live formula
        self.assertEqual(ws["B2"].number_format, '"$"#,##0.00')
        self.assertEqual(wb[wb.sheetnames[1]]["C1"].value, "Column 3")

    def test_empty_gives_a_valid_file(self):
        wb = load_workbook(io.BytesIO(xlsx_export.build_workbook([])))
        self.assertEqual(wb.sheetnames, ["Empty"])

    def test_safe_filename(self):
        self.assertEqual(xlsx_export.safe_filename("../../etc/passwd"), "etc_passwd.xlsx")
        self.assertEqual(xlsx_export.safe_filename("job_manager_1.xlsx"), "job_manager_1.xlsx")


class TestOptimisationSheets(unittest.TestCase):
    def test_every_section_is_exported(self):
        sheets = ca.optimisation_sheets(_optimisation())
        names = [s["name"] for s in sheets]
        for n in ("Summary", "Agents", "By product", "By workload", "By SKU", "Daily spend",
                  "Recommendations", "Optimisations", "Anomalies", "Forecast", "RCA"):
            self.assertIn(n, names)
        daily = next(s for s in sheets if s["name"] == "Daily spend")
        self.assertEqual(len(daily["rows"]), 30)
        prod = next(s for s in sheets if s["name"] == "By product")
        self.assertEqual({r[0] for r in prod["rows"]}, {"SQL", "JOBS"})
        wb = load_workbook(io.BytesIO(xlsx_export.build_workbook(sheets)))
        self.assertIn("Recommendations", wb.sheetnames)


@patch("routes.auth.get_current_user", return_value=USER)
class TestRoutes(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import app as flask_app
        flask_app.app.config["TESTING"] = True
        cls.client = flask_app.app.test_client()

    def test_optimisation_export(self, *_):
        with patch("routes.finops.build_optimisation", return_value=_optimisation()):
            r = self.client.get("/api/v1/finops/optimisation/export.xlsx?days=30")
        self.assertEqual(r.status_code, 200)
        self.assertIn("cost_optimisation_", r.headers["Content-Disposition"])
        self.assertIn("Summary", load_workbook(io.BytesIO(r.data)).sheetnames)

    def test_generic_export(self, *_):
        r = self.client.post("/api/v1/export/xlsx", headers={"X-Requested-With": "MigrationStudio"},
                             json={"filename": "job_manager_20270101.xlsx",
                                   "sheets": [{"name": "Jobs", "headers": ["Job", "Runs"], "rows": [["a", 3]]}]})
        self.assertEqual(r.status_code, 200)
        self.assertIn("job_manager_20270101.xlsx", r.headers["Content-Disposition"])
        ws = load_workbook(io.BytesIO(r.data))["Jobs"]
        self.assertEqual(ws["B2"].value, 3)

    def test_generic_export_needs_sheets(self, *_):
        r = self.client.post("/api/v1/export/xlsx", headers={"X-Requested-With": "MigrationStudio"}, json={})
        self.assertEqual(r.status_code, 400)


class TestJobsRange(unittest.TestCase):
    def test_custom_range_is_sent_to_the_jobs_api(self):
        import job_diagnostics as jd
        c = jd.Client.__new__(jd.Client)
        seen = {}

        def get(path, params):
            seen.update(params)
            return {"runs": [], "has_more": False}

        c._get = get
        c.list_runs(days=0, limit=25, start_ms=1000, end_ms=9000)
        self.assertEqual(seen["start_time_from"], 1000)
        self.assertEqual(seen["start_time_to"], 9000)


if __name__ == "__main__":
    unittest.main()
