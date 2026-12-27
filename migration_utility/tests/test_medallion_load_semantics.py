"""Full vs incremental loads must not duplicate data across reruns.

Full load    = truncate + reload: Bronze cleared before the SDP reload,
               Silver becomes exactly the latest snapshot.
Incremental  = upsert: Silver MERGEs the new batch on the primary key.
Bronze keeps the raw batch history only for incremental tables; Silver and
Reconciliation always work on its current state (_current_state).
"""

import ast
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import metadata_notebooks as mn
from metadata_notebooks import generate_metadata_notebooks

WS = "/Shared/DBX/MetadataPipeline"


def _nbs(mode):
    return {n["name"]: n["code"] for n in generate_metadata_notebooks("m", "s", "/l", WS, mode)["notebooks"]}


def _py(code):
    """Notebook source as plain Python (drop %run / %md magic lines)."""
    return "\n".join(l for l in code.splitlines() if not l.lstrip().startswith("# MAGIC"))


class TestGeneratedNotebooksParse(unittest.TestCase):
    def test_every_notebook_is_valid_python(self):
        for mode in ("standard", "dlt"):
            for name, code in _nbs(mode).items():
                with self.subTest(mode=mode, notebook=name):
                    ast.parse(_py(code))


class TestPrimaryKeys(unittest.TestCase):
    def setUp(self):
        ns = {}
        exec(mn._CURRENT_STATE_SRC, ns)
        self.pks = ns["_job_primary_keys"]

    def test_reads_list_string_and_missing(self):
        self.assertEqual(self.pks({"source_config": json.dumps({"primary_keys": ["AccountId", " Branch "]})}),
                         ["AccountId", "Branch"])
        self.assertEqual(self.pks({"source_config": json.dumps({"primary_keys": "A, B"})}), ["A", "B"])
        self.assertEqual(self.pks({"source_config": {"primary_keys": ["X"]}}), ["X"])
        self.assertEqual(self.pks({"source_config": None}), [])
        self.assertEqual(self.pks({"source_config": "not json"}), [])
        self.assertEqual(self.pks({}), [])


class TestCurrentStateShared(unittest.TestCase):
    def test_helper_is_in_common_functions_and_sdp_pipeline(self):
        common = _nbs("standard")["_Meta_CommonFunctions"]
        sdp = _nbs("dlt")["02_Meta_SDP_Pipeline"]
        for code in (common, sdp):
            self.assertIn("def _current_state(", code)
            self.assertIn("def _job_primary_keys(", code)
            self.assertIn("__last_full_batch", code)

    def test_current_state_starts_at_latest_full_snapshot(self):
        src = mn._CURRENT_STATE_SRC
        self.assertIn('_F.col("__load_type") == "full"', src)
        self.assertIn('_F.col("__batch_id") >= _F.col("__last_full_batch")', src)
        self.assertIn("row_number().over(_w)", src)


class TestFullLoadTruncatesBronze(unittest.TestCase):
    def test_sdp_extract_clears_bronze_after_landing_write(self):
        code = _nbs("dlt")["01_Meta_Extract"]
        land = code.index("(overwrite — watermark controls incrementality)")
        trunc = code.index('spark.sql(f"DELETE FROM {_brz_fqn}")')
        self.assertLess(land, trunc, "Bronze must only be cleared once the new snapshot has landed")
        self.assertIn('if PIPELINE_MODE == "dlt" and not (use_incremental and watermark):', code)


class TestSilver(unittest.TestCase):
    def test_sdp_silver_is_current_state_not_plain_dedup(self):
        code = _nbs("dlt")["02_Meta_SDP_Pipeline"]
        self.assertIn('current = _current_state(trimmed, _job_primary_keys(job), job.get("watermark_column") or "")', code)
        self.assertNotIn(".dropDuplicates()\n", code)
        self.assertIn("source_config, watermark_column", code)

    def test_standard_silver_merges_incremental_batches(self):
        code = _nbs("standard")["03_Meta_Silver"]
        self.assertIn('df = df.filter(F.col("__batch_id") == _latest_batch)', code)
        self.assertIn("MERGE WITH SCHEMA EVOLUTION INTO", code)
        self.assertIn("WHEN MATCHED THEN UPDATE SET *", code)
        self.assertNotIn('.mode("append")\n            .saveAsTable(silver_table)', code)
        self.assertIn("df_clean = _current_state(df_clean, PRIMARY_KEYS, WM_COL)", code)


class TestReconciliation(unittest.TestCase):
    def test_compares_source_with_bronze_current_state(self):
        code = _nbs("dlt")["04_Meta_Reconciliation"]
        self.assertIn("brz_df = _current_state(spark.table(BRONZE_TABLE)", code)
        self.assertIn("dedupe_without_key=False", code)


if __name__ == "__main__":
    unittest.main()
