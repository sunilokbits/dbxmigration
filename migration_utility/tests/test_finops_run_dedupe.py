"""wf_run_history stamps every stage row of a pipeline run with the whole run's duration;
FinOps must count that time (and the run) once, not once per stage."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import finops as fo


class TestRunDedupe(unittest.TestCase):
    def test_sql_splits_shared_window(self):
        q = fo.run_history_sql("c", "s", fo.parse_period({"days": 0}))
        self.assertIn("COUNT(*) OVER (PARTITION BY full_table", q)
        self.assertIn("SUM(COALESCE(duration_sec, 0) / k) AS secs", q)
        self.assertIn("table_runs", q)
        self.assertIn("duration_sec / COUNT(*) OVER", fo.calibration_sql("c", "s"))

    def test_summary_counts_pipeline_runs_once(self):
        # Two pipeline runs of 2479.8 s and 2245.1 s, each recorded as extract + dlt rows (as SQL returns them).
        rows = [{"d": "2026-12-26", "stage": st, "full_table": "banking.AccountTransaction", "status": "success",
                 "runs": 2, "secs": (2479.8 + 2245.1) / 2, "table_runs": 1.0, "table_failed": 0.0}
                for st in ("extract", "dlt_bronze_silver")]
        s = fo.summarize_runs(rows, {}, fo.parse_period({"days": 0}))
        t = s["by_table"][0]
        self.assertEqual(t["runs"], 2)
        self.assertAlmostEqual(t["hours"] * 60, (2479.8 + 2245.1) / 60, delta=0.5)    # ~78.7 min, not 157
        self.assertEqual(s["totals"]["runs"], 2)
        self.assertEqual(s["totals"]["total_time_sec"], 4725)

    def test_batch_job_time_not_doubled(self):
        rows = [{"full_table": "t", "s": 1000, "e": 3000, "secs": 2000}] * 2
        b = fo.batch_windows(rows)
        self.assertEqual(b["windows"][0]["job_time_sec"], 2000)
        self.assertEqual(b["windows"][0]["runs"], 1)


if __name__ == "__main__":
    unittest.main()


class TestSizeScope(unittest.TestCase):
    def test_same_name_in_other_catalog_is_ignored(self):
        tc = '{"bronze_catalog": "dbx_bronze", "silver_catalog": "dbx_silver", "target_schema": "snowflake"}'
        sc = fo.target_scope(tc)
        self.assertTrue(fo.in_scope("dbx_bronze.snowflake.shipments", sc))
        self.assertTrue(fo.in_scope("dbx_silver.snowflake.shipments", sc))
        self.assertFalse(fo.in_scope("silver_data.it.shipments", sc))
        self.assertTrue(fo.in_scope("any.where.t", fo.target_scope(None)))


class TestSizeSpeed(unittest.TestCase):
    def test_skips_missing_names_and_views_and_caches(self):
        from unittest.mock import patch
        import routes.finops as rf
        rf._SIZE_CACHE.clear()
        seen = []
        tc = '{"bronze_catalog": "dbx_bronze", "silver_catalog": "dbx_silver", "target_schema": "snowflake"}'

        def rows(uc, sql, wh):
            seen.append(sql)
            if "wf_job_metadata" in sql:
                return [{"full_table": "ECOM.SHIPMENTS", "table_name": "SHIPMENTS", "target_config": tc}]
            if "information_schema" in sql:
                return [{"table_catalog": "dbx_silver", "table_schema": "snowflake", "table_name": "shipments",
                         "table_type": "MATERIALIZED_VIEW"},
                        {"table_catalog": "dbx_bronze", "table_schema": "snowflake", "table_name": "shipments",
                         "table_type": "STREAMING_TABLE"}]
            if sql.startswith("DESCRIBE DETAIL `dbx_bronze`"):
                return [{"sizeInBytes": "116097268473"}]
            if sql.startswith("DESCRIBE TABLE EXTENDED"):
                return []
            raise AssertionError("unexpected statement: " + sql)

        with patch.object(rf, "_rows", side_effect=rows), patch.object(rf, "get_config", return_value={}):
            sizes, *_ = rf._sizes(None, "w", "c", "s", {"ecom.shipments"})
            n1 = len(seen)
            rf._sizes(None, "w", "c", "s", {"ecom.shipments"})
        self.assertEqual(sizes["ECOM.SHIPMENTS"], 116097268473)
        self.assertFalse(any(q.startswith("DESCRIBE DETAIL `dbx_silver`") for q in seen))   # MV: no DETAIL
        self.assertEqual(len(seen) - n1, 2)        # second load: only the two lookups, sizes from cache

    def test_no_tables_loaded_in_period_means_no_size(self):
        from unittest.mock import patch
        import routes.finops as rf
        import finops as fo
        with patch.object(rf, "_rows", return_value=[{"full_table": "ECOM.SHIPMENTS", "table_name": "SHIPMENTS"}]):
            sizes, note, _, _ = rf._sizes(None, "w", "c", "s", set())
        self.assertEqual(sizes, {})
        self.assertIn("no tables loaded", note)
        s = {"totals": {}, "by_table": [], "by_table_all": []}
        fo.attach_size(s, sizes, note)
        self.assertIsNone(s["totals"]["data_gb"])
