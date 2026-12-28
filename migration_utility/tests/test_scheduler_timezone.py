"""Scheduler: IST/UTC time zones, real cron parsing, stale "Running" history."""

import os
import sys
import unittest
from datetime import datetime, timezone
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import routes.scheduler as sc

UTC = timezone.utc


class TestTimezones(unittest.TestCase):
    def test_once_typed_in_ist_runs_at_that_ist_time(self):
        nxt = sc._compute_next_run("once", "", None, "", "2026-12-28T11:20", tz="Asia/Kolkata")
        self.assertEqual(datetime.fromisoformat(nxt), datetime(2026, 12, 28, 5, 50, tzinfo=UTC))
        self.assertEqual(sc._localize_once("2026-12-28T11:20", "Asia/Kolkata"), "2026-12-28T11:20:00+05:30")

    def test_older_schedules_stay_utc(self):
        nxt = sc._compute_next_run("once", "", None, "", "2026-12-28T11:20")
        self.assertEqual(datetime.fromisoformat(nxt), datetime(2026, 12, 28, 11, 20, tzinfo=UTC))
        self.assertEqual(sc._clean_tz("Europe/Paris"), "UTC")

    def test_daily_cron_in_ist(self):
        after = datetime(2026, 12, 28, 1, 0, tzinfo=UTC)          # 06:30 IST
        self.assertEqual(sc.cron_next("0 9 * * *", after, "Asia/Kolkata"), datetime(2026, 12, 28, 3, 30, tzinfo=UTC))
        self.assertEqual(sc.cron_next("0 9 * * *", after, "UTC"), datetime(2026, 12, 28, 9, 0, tzinfo=UTC))

    def test_cron_steps_ranges_lists_weekday(self):
        after = datetime(2026, 12, 28, 7, 10, tzinfo=UTC)          # Monday
        self.assertEqual(sc.cron_next("0 */6 * * *", after, "UTC"), datetime(2026, 12, 28, 12, 0, tzinfo=UTC))
        self.assertEqual(sc.cron_next("15,45 * * * *", after, "UTC"), datetime(2026, 12, 28, 7, 15, tzinfo=UTC))
        self.assertEqual(sc.cron_next("0 0 * * 1", after, "UTC"), datetime(2027, 1, 4, 0, 0, tzinfo=UTC))
        self.assertEqual(sc.cron_next("30 8 1 * *", after, "UTC"), datetime(2027, 1, 1, 8, 30, tzinfo=UTC))
        self.assertEqual(sc.cron_next("0 9-17/4 * * *", after, "UTC"), datetime(2026, 12, 28, 9, 0, tzinfo=UTC))
        for bad in ("", "* * *", "61 * * * *", "x * * * *"):
            self.assertIsNone(sc.cron_next(bad, after, "UTC"), bad)

    def test_description_names_the_zone(self):
        self.assertEqual(sc._describe({"type": "cron", "cron": "0 9 * * *", "timezone": "Asia/Kolkata"}),
                         "Cron: 0 9 * * * (IST)")
        self.assertEqual(sc._describe({"type": "once", "once_at": "2026-12-28T11:20:00+05:30",
                                       "timezone": "Asia/Kolkata"}), "Once at 2026-12-28 11:20 IST")


class FakeConn:
    def __init__(self, *a):
        pass

    def get_run_status(self, run_id):
        if run_id == 1:
            return {"success": False, "message": "Run 1 does not exist."}
        if run_id == 2:
            return {"success": True, "life_cycle": "TERMINATED", "result_state": "CANCELED"}
        return {"success": True, "life_cycle": "RUNNING", "result_state": ""}


class TestStaleHistory(unittest.TestCase):
    def test_missing_and_finished_runs_resolve(self):
        hist = [{"result": "running", "timestamp": "2026-09-21T10:00:00+00:00", "details": "1 | https://x/run/1"},
                {"result": "running", "timestamp": "2026-12-28T10:00:00+00:00", "details": "2 | https://x/run/2"},
                {"result": "running", "timestamp": datetime.now(UTC).isoformat(), "details": "3 | https://x/run/3"}]
        data = {"schedules": [{"schedule_id": "s"}], "history": hist}
        saved = {}
        with patch.object(sc, "_load_schedules_local", return_value=data), \
             patch.object(sc, "_save_schedules_local", side_effect=lambda d: saved.update(d)), \
             patch.object(sc, "get_config", return_value={"databricks_host": "https://h"}), \
             patch.object(sc, "get_databricks_token", return_value="t"), \
             patch("databricks_connector.DatabricksConnector", FakeConn), \
             patch.object(sc.wfm, "scheduler_update_history_result"):
            sc._scheduler_tick_inner()
        self.assertEqual([h["result"] for h in hist], ["unknown", "canceled", "running"])
        self.assertIn("no longer exists", hist[0]["details"])


if __name__ == "__main__":
    unittest.main()
