"""FinOps: rows and columns migrated, totals rows on the page."""
import os
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import finops as fo
from tests.test_finops import RUN_ROWS, BILL_ROWS, USER, CFG, FakeUC

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

VOL_ROWS = [
    # Orders: extract and the SDP load both report rows -> only extract counts.
    {"full_table": "dbo.Orders", "stage": "extract", "runs": "2", "rows_n": "1000000"},
    {"full_table": "dbo.Orders", "stage": "dlt_bronze_silver", "runs": "2", "rows_n": "1000000"},
    # Customers: no extract row count -> falls back to the SDP stage.
    {"full_table": "dbo.Customers", "stage": "extract", "runs": "1", "rows_n": "0"},
    {"full_table": "dbo.Customers", "stage": "dlt_bronze_silver", "runs": "1", "rows_n": "250000"},
]
COL_ROWS = [
    {"t": "dbo.orders", "cols": "12", "row_estimate": "1000000"},
    {"t": "dbo.customers", "cols": "8", "row_estimate": "250000"},
    {"t": "dbo.unused", "cols": "40", "row_estimate": "9"},          # not migrated in the period
]


class TestVolumePure(unittest.TestCase):
    def test_rows_and_columns_totals(self):
        s = fo.attach_volume(fo.summarize_runs(RUN_ROWS, {"dbu_price": 0.5, "dbus_per_hour": 2}, 30), VOL_ROWS, COL_ROWS)
        t = s["totals"]
        self.assertEqual(t["rows"], 1_250_000)
        self.assertEqual(t["row_tables"], 2)
        self.assertEqual(t["successful_loads"], 3)            # 2 Orders extracts + 1 Customers SDP load
        self.assertEqual(t["columns"], 20)                    # unused table is not counted
        self.assertEqual((t["column_tables"], t["avg_columns"]), (2, 10.0))
        self.assertEqual(t["cost_per_million_rows"], round(3.5 / 1.25, 4))
        orders = next(x for x in s["by_table"] if x["name"] == "dbo.Orders")
        self.assertEqual((orders["rows"], orders["columns"]), (1_000_000, 12))
        items = next(x for x in s["by_table"] if x["name"] == "dbo.Items")
        self.assertEqual((items["rows"], items["columns"]), (None, None))
        self.assertIn("1,000,000 rows, 12 columns", fo.chat_context(s))

    def test_names_are_matched_loosely(self):
        self.assertEqual(fo._tkey("[ECOM].[Shipments]"), "ecom.shipments")
        self.assertEqual(fo._tkey("main.ecom.shipments"), "ecom.shipments")
        s = fo.attach_volume(fo.summarize_runs([], {}, 30),
                             [{"full_table": "ECOM.SHIPMENTS", "stage": "extract", "runs": 1, "rows_n": 5}],
                             [{"t": "ecom.shipments", "cols": 7}])
        self.assertEqual((s["totals"]["rows"], s["totals"]["columns"]), (5, 7))

    def test_no_data_gives_none_not_zero(self):
        s = fo.attach_volume(fo.summarize_runs([], {}, 30), [], [], "no saved source discovery")
        t = s["totals"]
        self.assertEqual((t["rows"], t["columns"], t["cost_per_million_rows"], t["successful_loads"]),
                         (None, None, None, None))
        self.assertEqual(s["volume"]["note"], "no saved source discovery")

    def test_actual_mode_tables_get_rows(self):
        s = fo.attach_volume(fo.summarize_billing(BILL_ROWS, 30), VOL_ROWS, COL_ROWS)
        self.assertEqual(s["by_table"][0]["rows"], 1_000_000)
        self.assertEqual(s["totals"]["rows"], 1_250_000)

    def test_sql(self):
        v = fo.volume_sql("cat", "sch", 7)
        self.assertIn("lower(status) = 'success'", v)
        self.assertIn("INTERVAL 7 DAYS", v)
        self.assertNotIn("AND  GROUP", fo.volume_sql("cat", "sch", 0))
        self.assertIn("`cat`.`sch`.`wf_source_tables`", fo.columns_sql("cat", "sch"))
        with self.assertRaises(ValueError):
            fo.columns_sql("c`; x", "s")


def fake_rows(missing_sources=False):
    def run(uc, sql, wh_id):
        if "system.billing" in sql:
            raise RuntimeError("INSUFFICIENT_PERMISSIONS")
        if "wf_source_tables" in sql:
            if missing_sources:
                raise RuntimeError("[TABLE_OR_VIEW_NOT_FOUND] wf_source_tables")
            return COL_ROWS
        if "rows_processed" in sql and "lower(status) = 'success'" in sql:
            return VOL_ROWS
        return RUN_ROWS
    return run


@patch("routes.auth.get_current_user", return_value=USER)
@patch("routes.finops.get_config", return_value=CFG)
@patch("routes.finops.get_databricks_token", return_value="tok")
@patch("routes.finops.UnityCatalogExecutor", FakeUC)
@patch("routes.finops._migration_pipelines", return_value={})
class TestVolumeRoute(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import app as flask_app
        cls.client = flask_app.app.test_client()

    def setUp(self):
        import routes.finops as rf
        rf._CACHE.clear()

    def test_summary_has_rows_and_columns(self, *_):
        with patch("routes.finops._rows", side_effect=fake_rows()):
            d = self.client.get("/api/v1/finops/summary?days=30").get_json()
        self.assertTrue(d["success"])
        self.assertEqual((d["totals"]["rows"], d["totals"]["columns"]), (1_250_000, 20))

    def test_missing_source_tables_does_not_fail_the_page(self, *_):
        with patch("routes.finops._rows", side_effect=fake_rows(missing_sources=True)):
            d = self.client.get("/api/v1/finops/summary?days=30").get_json()
        self.assertTrue(d["success"])
        self.assertEqual(d["totals"]["rows"], 1_250_000)
        self.assertIsNone(d["totals"]["columns"])
        self.assertIn("column counts are unavailable", d["volume"]["note"])


class TestVolumeUi(unittest.TestCase):
    def test_page_wiring(self):
        html = open(os.path.join(HERE, "templates", "index.html"), encoding="utf-8").read()
        js = open(os.path.join(HERE, "static", "finops.js"), encoding="utf-8").read()
        for el in ("foKpiRows", "foKpiCols", "foTablesSub"):
            self.assertIn(f'id="{el}"', html)
            self.assertIn(el, js)
        self.assertIn("<tfoot>", js)
        self.assertIn("Total · ", js)
        self.assertIn("per 1M rows", js)


if __name__ == "__main__":
    unittest.main()
