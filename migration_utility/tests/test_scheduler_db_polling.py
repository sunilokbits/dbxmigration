"""The 60-second scheduler tick must not query Databricks on every tick (it kept the SQL warehouse awake)."""

import os
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import routes.scheduler as sch


class TestTickDoesNotPollDb(unittest.TestCase):
    def setUp(self):
        sch._db_copy.update(t=0.0, data=None)

    def _run(self, db, path):
        with patch.object(sch, "SCHEDULE_PATH", path), \
                patch.object(sch.wfm, "scheduler_load_all", return_value=db) as load:
            for _ in range(5):
                sch._scheduler_tick()
        return load.call_count

    def test_empty_everywhere_reads_db_once(self):
        path = os.path.join(os.path.dirname(__file__), "_tmp_no_such_dir", "s.json")
        self.assertEqual(self._run({"schedules": [], "history": []}, path), 1)

    def test_unwritable_file_with_db_schedules_reads_db_once(self):
        path = os.path.join(os.path.dirname(__file__), "_tmp_no_such_dir", "s.json")   # parent missing -> OSError
        db = {"schedules": [{"schedule_id": "a", "status": "paused", "type": "once"}], "history": []}
        self.assertEqual(self._run(db, path), 1)

    def test_schedule_change_forces_reread(self):
        path = os.path.join(os.path.dirname(__file__), "_tmp_no_such_dir", "s.json")
        with patch.object(sch, "SCHEDULE_PATH", path), \
                patch.object(sch.wfm, "scheduler_load_all", return_value={"schedules": [], "history": []}) as load:
            sch._scheduler_tick()
            sch._save_schedules_local({"schedules": [], "history": []})   # a UI change (write fails here)
            sch._db_copy.update(t=0.0)                                   # ...and its copy has aged out
            sch._scheduler_tick()
        self.assertEqual(load.call_count, 2)


if __name__ == "__main__":
    unittest.main()
