"""FinOps run time: real per-stage durations, Total time, and the Excel export."""

import io
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import finops as fo
import pipeline_jobs as pj

MIN = 60_000  # ms


def _task(key, start_min, end_min):
    return {"task_key": key, "start_time": 1_000_000 + start_min * MIN, "end_time": 1_000_000 + end_min * MIN}


class TestStageDurations(unittest.TestCase):
    def test_sdp_job_run(self):
        # banking.AccountTransaction, 28 Dec: extract 28m58s, pipeline 5m23s, then
        # cleanup / dq_metrics / reconciliation in parallel (51s, 53s, 2m59s).
        tasks = [
            {"task_key": "extract", "start_time": 0 + 1, "end_time": 1738_000 + 1},
            {"task_key": "bronze_silver", "start_time": 1800_000, "end_time": 1800_000 + 323_000},
            {"task_key": "cleanup", "start_time": 2200_000, "end_time": 2200_000 + 51_000},
            {"task_key": "dq_metrics", "start_time": 2200_000, "end_time": 2200_000 + 53_000},
            {"task_key": "reconciliation", "start_time": 2200_000, "end_time": 2200_000 + 179_000},
        ]
        d = pj.stage_durations(tasks)
        self.assertEqual(d["extract"], 1738.0)
        self.assertEqual(d["dlt_bronze_silver"], 323.0 + 51 + 53 + 179)
        self.assertAlmostEqual(sum(d.values()) / 60, 39.07, places=2)   # every task counted once

    def test_standard_job_run_and_missing_timing(self):
        tasks = [_task("extract", 0, 10), _task("bronze", 10, 15), _task("silver", 15, 18),
                 _task("reconciliation", 15, 17), {"task_key": "cleanup", "start_time": 0, "end_time": 0}]
        self.assertEqual(pj.stage_durations(tasks),
                         {"extract": 600.0, "landing_to_bronze": 300.0, "bronze_to_silver": 300.0})
        self.assertEqual(pj.stage_durations([]), {})


class TestTimeFormat(unittest.TestCase):
    def test_fmt_duration(self):
        self.assertEqual(fo.fmt_duration(0), "0s")
        self.assertEqual(fo.fmt_duration(45), "45s")
        self.assertEqual(fo.fmt_duration(0.85 * 3600), "51m 0s")
        self.assertEqual(fo.fmt_duration(2242), "37m 22s")
        self.assertEqual(fo.fmt_duration(5.96 * 3600), "5h 57m")


ROWS = [
    {"d": "2026-12-28", "stage": "extract", "full_table": "banking.CardAuthorization", "status": "success",
     "runs": 1, "secs": 2400},
    {"d": "2026-12-28", "stage": "dlt_bronze_silver", "full_table": "banking.CardAuthorization", "status": "success",
     "runs": 1, "secs": 660},
] + [
    {"d": "2026-12-28", "stage": "extract", "full_table": f"s.t{i}", "status": "success", "runs": 1, "secs": 60}
    for i in range(12)
]


class TestSummaryAndExport(unittest.TestCase):
    def setUp(self):
        self.s = fo.summarize_runs(ROWS, {}, 0)

    def test_total_time_and_all_tables(self):
        t = self.s["totals"]
        self.assertEqual(t["total_time_sec"], 2400 + 660 + 12 * 60)
        self.assertEqual(len(self.s["by_table"]), 10)
        self.assertEqual(len(self.s["by_table_all"]), 13)

    def test_volume_reaches_every_table(self):
        fo.attach_volume(self.s, [{"full_table": "s.t11", "stage": "extract", "runs": 1, "rows_n": 5}], [])
        row = next(x for x in self.s["by_table_all"] if x["name"] == "s.t11")
        self.assertEqual(row["rows"], 5)

    def test_excel_workbook(self):
        from openpyxl import load_workbook
        self.s.update(period_label="All time", source="m.s.wf_run_history", generated_at="2026-12-28T05:00:00Z")
        wb = load_workbook(io.BytesIO(fo.summary_to_xlsx(self.s)))
        self.assertEqual(wb.sheetnames, ["Summary", "Tables", "Stages", "Daily spend"])
        summary = {r[0]: r[1] for r in wb["Summary"].iter_rows(min_row=2, values_only=True)}
        self.assertEqual(summary["Total job time (sum of all stage runs)"], "1h 3m")
        tables = list(wb["Tables"].iter_rows(values_only=True))
        self.assertEqual(tables[0][:6], ("Table", "Runs", "Failed runs", "Job time", "Hours", "Size (GB)"))
        self.assertEqual(len(tables), 1 + 13 + 1)          # header, every table, total
        self.assertEqual(tables[1][0], "banking.CardAuthorization")
        self.assertEqual(tables[1][3], "51m 0s")
        self.assertEqual(tables[-1][0], "Total")

    def test_actual_mode_workbook(self):
        from openpyxl import load_workbook
        s = fo.summarize_billing([{"d": "2026-12-28", "product": "JOBS", "workload": "Migration Studio - X - a.b",
                                   "dbus": 2, "cost": 1.5}], 0)
        wb = load_workbook(io.BytesIO(fo.summary_to_xlsx(s)))
        self.assertEqual(wb.sheetnames, ["Summary", "Tables", "Products", "Daily spend"])
        self.assertEqual(wb["Tables"]["A1"].value, "Table")


if __name__ == "__main__":
    unittest.main()


class TestBatchTimeAndSize(unittest.TestCase):
    def test_parallel_runs_count_once(self):
        # 3 tables in parallel 0-30 min, 0-60 min, 10-40 min; second batch 120-130 min
        m = 60
        rows = [{"full_table": "a", "s": 1000, "e": 1000 + 30 * m}, {"full_table": "b", "s": 1000, "e": 1000 + 60 * m},
                {"full_table": "c", "s": 1000 + 10 * m, "e": None, "secs": 30 * m},
                {"full_table": "d", "s": 1000 + 120 * m, "e": 1000 + 130 * m}]
        b = fo.batch_windows(rows)
        self.assertEqual(b["elapsed_sec"], 70 * m)
        self.assertEqual(b["batches"], 2)
        self.assertEqual(b["peak_parallel"], 3)
        self.assertEqual([w["tables"] for w in b["windows"]], [3, 1])

    def test_sequential_stages_of_one_table(self):
        rows = [{"full_table": "a", "s": 0 + 10, "e": 100}, {"full_table": "a", "s": 100, "e": 160}]
        b = fo.batch_windows(rows)
        self.assertEqual((b["elapsed_sec"], b["batches"], b["peak_parallel"]), (150, 1, 1))

    def test_empty(self):
        self.assertIsNone(fo.batch_windows([])["elapsed_sec"])

    def test_attach_size_and_throughput(self):
        s = fo.summarize_runs([{"d": "2026-12-28", "stage": "extract", "full_table": "banking.Account",
                                "status": "success", "runs": "1", "secs": "3600"}], {}, 30)
        fo.attach_size(s, {"banking.Account": 5 * 1024 ** 3})
        fo.attach_batch(s, [{"full_table": "banking.Account", "s": 1000, "e": 2800}])
        t = s["totals"]
        self.assertEqual((t["data_gb"], t["batch_time_sec"], t["gb_per_hour"]), (5.0, 1800, 10.0))
        self.assertEqual(s["by_table_all"][0]["gb"], 5.0)

    def test_silver_candidates(self):
        tc = {"layer_mapping": {"bronze": {"catalog": "dbx_bronze", "schema": "azuresql"},
                                "silver": {"catalog": "dbx_silver", "schema": "azuresql"}}}
        self.assertEqual(fo.silver_candidates("Account", tc)[0], "dbx_silver.azuresql.account")
        same = {"bronze_catalog": "c", "target_schema": "s"}
        self.assertEqual(fo.silver_candidates("Account", same)[0], "c.s.silver_account")
        self.assertEqual(fo.silver_candidates("Account", "{}"), [])
        self.assertEqual(fo.silver_candidates("x;drop", same), [])


class TestBatchesAndExcel(unittest.TestCase):
    ROWS = [{"full_table": "a", "s": 1766900000, "e": 1766901800}, {"full_table": "b", "s": 1766900100, "e": 1766902000},
            {"full_table": "a", "s": 1766930000, "e": 1766931000}]

    def test_names_per_day_in_timezone(self):
        w = fo.name_batches(fo.batch_windows(self.ROWS)["windows"], "Asia/Kolkata")
        self.assertEqual(len(w), 2)
        self.assertTrue(w[0]["name"].endswith("· Batch 1 (11:03–11:36)"), w[0]["name"])
        self.assertIn("Batch 2", w[1]["name"])
        self.assertEqual(w[0]["id"], "1766900000-1766902000")
        self.assertEqual((w[0]["tables"], w[0]["peak_parallel"], w[0]["runs"]), (2, 2, 2))

    def test_gap_tolerance_joins_waves(self):
        rows = [{"full_table": "a", "s": 1766900000, "e": 1766900600},
                {"full_table": "b", "s": 1766900600 + 600, "e": 1766901800}]     # 10 min gap
        self.assertEqual(fo.batch_windows(rows)["batches"], 1)

    def test_batch_filter_period(self):
        p = fo.parse_period({"days": 30, "batches": "1766900000-1766902000,1766930000-1766931000", "tz": "Asia/Kolkata"})
        self.assertEqual(p["windows"], [(1766900000, 1766902000), (1766930000, 1766931000)])
        self.assertIn("BETWEEN 1766930000 AND 1766931000", fo._ts_filter("started_at", p))
        self.assertNotEqual(fo.period_key(p), fo.period_key(fo.parse_period({"days": 30})))
        self.assertNotIn("windows", fo.without_windows(p))
        with self.assertRaises(ValueError):
            fo.parse_period({"batches": "1;drop"})

    def test_excel_has_batch_time_size_and_batches(self):
        from openpyxl import load_workbook
        s = fo.summarize_runs([{"d": "2026-12-28", "stage": "extract", "full_table": "a", "status": "success",
                                "runs": "3", "secs": "5400"}], {}, 30)
        fo.attach_size(s, {"a": 3 * 1024 ** 3})
        fo.attach_batch(s, self.ROWS, "Asia/Kolkata")
        wb = load_workbook(io.BytesIO(fo.summary_to_xlsx(s)))
        self.assertIn("Batches", wb.sheetnames)
        summ = {r[0]: r[1] for r in wb["Summary"].iter_rows(min_row=2, values_only=True)}
        self.assertEqual(summ["Batch time (wall-clock, parallel jobs)"], "50m 0s")
        self.assertEqual(summ["Data size (GB)"], 3.0)
        self.assertEqual(summ["Peak tables in parallel"], 2)
        b = list(wb["Batches"].iter_rows(values_only=True))
        self.assertEqual(b[0][1], "Start (Asia/Kolkata)")
        self.assertEqual(len(b), 3)
