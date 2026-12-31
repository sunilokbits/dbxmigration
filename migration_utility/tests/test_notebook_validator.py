"""Deploy page Validate step: notebook_validator.py + routes/validate.py.

Everything here is offline: the SQL warehouse, source database and Databricks
Jobs API are replaced with fakes.
"""

import importlib.util
import json
import os
import sys
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import notebook_validator as nv
from sp_converter import get_separate_pyspark_codes

PROC = """CREATE PROCEDURE dbo.sp_GetEmployeeDetails
    @DepartmentId INT,
    @MinSalary DECIMAL(10,2) = 0
AS
BEGIN
    SET NOCOUNT ON;
    SELECT e.EmployeeId, e.FirstName, ISNULL(e.Email,'n/a') AS Email, d.DepartmentName, e.Salary
    FROM dbo.Employees e
    INNER JOIN dbo.Departments d ON e.DepartmentId = d.DepartmentId
    WHERE e.DepartmentId = @DepartmentId AND e.Salary >= @MinSalary
END"""

GOOD_NB = '''
from pyspark.sql import functions as F
dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "default")
dbutils.widgets.text("DepartmentId", "")
dbutils.widgets.text("MinSalary", "0")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
DepartmentId = dbutils.widgets.get("DepartmentId")
MinSalary = dbutils.widgets.get("MinSalary")
e = spark.table(f"`{catalog}`.`{schema}`.`Employees`").alias("e")
d = spark.table(f"`{catalog}`.`{schema}`.`Departments`").alias("d")
result_df = (e.join(d, F.col("e.DepartmentId") == F.col("d.DepartmentId"))
    .filter(F.expr(f"e.DepartmentId = {DepartmentId} AND e.Salary >= {MinSalary}"))
    .select("e.EmployeeId", "e.FirstName", F.coalesce(F.col("e.Email"), F.lit("n/a")).alias("Email"),
            "d.DepartmentName", "e.Salary"))
display(result_df)
'''


def _status(result, cid):
    return next((c["status"] for c in result["checks"] if c["id"] == cid), None)


class TestSourceParsing(unittest.TestCase):
    def test_params_tables_aliases_columns(self):
        p = nv.parse_source_sql(PROC)
        self.assertEqual(p["object_type"], "stored_procedure")
        self.assertEqual([x["name"] for x in p["params"]], ["DepartmentId", "MinSalary"])
        self.assertEqual(p["params"][1]["default"], "0")
        self.assertEqual(p["tables"], ["dbo.Employees", "dbo.Departments"])
        self.assertEqual(p["aliases"], {"e": "dbo.Employees", "d": "dbo.Departments"})
        self.assertEqual(p["output_columns"], ["EmployeeId", "FirstName", "Email", "DepartmentName", "Salary"])
        self.assertTrue(p["read_only"])

    def test_writes_temp_tables_cursors_and_dynamic_sql(self):
        sql = """CREATE PROC dbo.p AS
        BEGIN
          SELECT * INTO #t FROM dbo.Src s;
          UPDATE l SET x = 1 FROM #t l;
          DECLARE c CURSOR FOR SELECT id FROM dbo.Src;
          FETCH NEXT FROM c INTO @id;
          INSERT INTO dbo.Target (id) SELECT id FROM #t;
          EXEC sp_executesql @sql;
        END"""
        p = nv.parse_source_sql(sql)
        self.assertEqual(p["writes"], [{"op": "INSERT", "table": "dbo.Target"}])
        self.assertNotIn("c", [t.lower() for t in p["tables"]])
        self.assertNotIn("l", [t.lower() for t in p["tables"]])
        self.assertTrue(p["dynamic_sql"])
        self.assertFalse(p["read_only"])


class TestStaticValidation(unittest.TestCase):
    def test_correct_conversion_passes(self):
        r = nv.static_validate("dbo.sp_GetEmployeeDetails", "stored_procedure", PROC, GOOD_NB)
        self.assertEqual(r["status"], nv.PASS, json.dumps(r["checks"], indent=1))
        self.assertTrue(r["read_only"])

    def test_auto_converter_output_flags_unaliased_joins_and_lost_default(self):
        # The regex auto-converter keeps "e." / "d." qualifiers without
        # .alias()-ing the DataFrames — a guaranteed AnalysisException.
        conv = get_separate_pyspark_codes(["dbo.sp_GetEmployeeDetails"],
                                          {"dbo.sp_GetEmployeeDetails": {"type": "stored_procedure", "code": PROC}})
        f = conv["files"][0]
        r = nv.static_validate(f["name"], f["object_type"], PROC, f["code"], conv["helper_code"])
        self.assertEqual(r["status"], nv.FAIL)
        self.assertEqual(_status(r, "aliases"), nv.FAIL)
        self.assertEqual(_status(r, "params"), nv.WARN)

    def test_syntax_error_fails_fast(self):
        r = nv.static_validate("x", "view", "CREATE VIEW x AS SELECT 1 AS a", "df = spark.table('t'\n")
        self.assertEqual(r["status"], nv.FAIL)
        self.assertEqual([c["id"] for c in r["checks"]], ["syntax"])

    def test_missing_param_undefined_name_and_tsql_leftover(self):
        nb = GOOD_NB.replace('dbutils.widgets.text("MinSalary", "0")\n', "") \
                    .replace('MinSalary = dbutils.widgets.get("MinSalary")\n', "") \
                    .replace("{MinSalary}", "@MinSalary") + "\nprint(undefined_thing)\n"
        r = nv.static_validate("p", "stored_procedure", PROC, nb)
        self.assertEqual(_status(r, "params"), nv.FAIL)
        self.assertEqual(_status(r, "names"), nv.FAIL)
        self.assertEqual(_status(r, "tsql"), nv.WARN)

    def test_lost_source_write_is_warned(self):
        sql = "CREATE PROCEDURE dbo.p AS BEGIN INSERT INTO dbo.T (a) SELECT a FROM dbo.S END"
        r = nv.static_validate("p", "stored_procedure", sql, "df = spark.table('main.default.S')\ndisplay(df)")
        self.assertEqual(_status(r, "writes"), nv.WARN)
        self.assertFalse(r["read_only"])

    def test_helper_names_count_as_defined(self):
        r = nv.static_validate("v", "view", "CREATE VIEW v AS SELECT a FROM dbo.S",
                               "df = spark.table('S').withColumn('a', calc_tax('a'))",
                               helper_code="def calc_tax(x):\n    return x\n")
        self.assertEqual(_status(r, "names"), nv.PASS)

    def test_missing_source_sql_is_a_warning_not_a_crash(self):
        r = nv.static_validate("v", "view", "", "df = spark.table('S')")
        self.assertEqual(_status(r, "source"), nv.WARN)

    def test_builtin_templates_do_not_fail(self):
        """No false positives from the structural checks on generated (non-template)
        conversions. The logic comparison is excluded here: generic conversions are
        rough drafts; the demo templates are held to the logic check below."""
        from stored_procedures import ALL_OBJECTS
        names = [k for k, o in ALL_OBJECTS.items() if o.get("object_type") in ("stored_procedure", "view")]
        conv = get_separate_pyspark_codes(names)
        for f in conv["files"]:
            r = nv.static_validate(f["name"], f["object_type"], ALL_OBJECTS[f["name"]]["code"], f["code"], conv["helper_code"])
            structural = [c for c in r["checks"] if not c["id"].startswith("logic")]
            self.assertNotEqual(nv.overall(structural), nv.FAIL, f"{f['name']}: {json.dumps(structural, indent=1)}")

    def test_demo_templates_match_source_logic(self):
        """Every built-in demo template (procedures and views) must pass the
        source ⇄ target logic comparison and never FAIL validation."""
        from stored_procedures import ALL_OBJECTS
        from sp_converter import PYSPARK_TEMPLATES, PYSPARK_VIEWS
        names = list(PYSPARK_TEMPLATES) + list(PYSPARK_VIEWS)
        conv = get_separate_pyspark_codes(names)
        self.assertEqual(sorted(f["name"] for f in conv["files"]), sorted(names))
        for f in conv["files"]:
            src = ALL_OBJECTS[f["name"]]
            r = nv.static_validate(f["name"], f["object_type"], src["code"], f["code"], conv["helper_code"])
            self.assertNotEqual(r["status"], nv.FAIL, f["name"])
            self.assertTrue(r["logic"], f["name"])
            self.assertEqual([m for m in r["logic"] if m["status"] != nv.PASS], [], f["name"])
            self.assertNotIn("SparkSession.builder", f["code"], f["name"])  # spark is predefined

    def test_read_only_sources_give_read_only_templates(self):
        """Views and the SELECT-only GL report must not write, so Run & compare can execute them."""
        from stored_procedures import ALL_OBJECTS
        names = ["VW_CustomerOrderSummary", "VW_ProductInventoryStatus", "VW_FinancialPeriodSummary",
                 "SP_Financial_Reporting_GL"]
        conv = get_separate_pyspark_codes(names)
        for f in conv["files"]:
            r = nv.static_validate(f["name"], f["object_type"], ALL_OBJECTS[f["name"]]["code"], f["code"], conv["helper_code"])
            self.assertTrue(r["read_only"], f["name"])
            self.assertIn("result_df", f["code"], f["name"])


class TestCatalogCheck(unittest.TestCase):
    def setUp(self):
        self.static = nv.static_validate("p", "stored_procedure", PROC, GOOD_NB)

    def test_missing_table_fails(self):
        q = MagicMock(return_value=[{"t": "employees", "c": "employeeid"}])
        c = nv.catalog_validate(self.static, "silver", "hr", q)
        self.assertEqual(c["status"], nv.FAIL)
        # the real (source-cased) name, plus where else it was looked for
        self.assertTrue(any(i.lower().startswith("silver.hr.departments") for i in c["items"]), c["items"])
        self.assertIn("`silver`.information_schema.columns", q.call_args_list[0][0][0])

    def test_all_tables_present(self):
        rows = [{"t": t, "c": c} for t in ("employees", "departments")
                for c in ("employeeid", "firstname", "email", "departmentname", "salary", "departmentid")]
        c = nv.catalog_validate(self.static, "silver", "hr", lambda sql: rows)
        self.assertEqual(c["status"], nv.PASS)

    def test_bad_identifier_is_skipped_without_querying(self):
        q = MagicMock()
        c = nv.catalog_validate(self.static, "silver; DROP", "hr", q)
        self.assertEqual(c["status"], nv.SKIP)
        q.assert_not_called()


class TestMultipleTargets(unittest.TestCase):
    """Comma-separated catalogs × schemas in the validation target."""

    @staticmethod
    def _uc(sql):
        # silver.hr has employees; gold.hr has departments
        rows = []
        if "`silver`" in sql and "'hr'" in sql:
            rows += [{"s": "hr", "t": "employees", "c": c} for c in ("employeeid", "firstname", "salary", "departmentid", "email")]
        if "`gold`" in sql and "'hr'" in sql:
            rows += [{"s": "hr", "t": "departments", "c": c} for c in ("departmentid", "departmentname")]
        return rows

    def setUp(self):
        self.static = nv.static_validate("p", "stored_procedure", PROC, GOOD_NB)

    def test_parse_targets(self):
        self.assertEqual(nv.parse_targets("silver, gold", "hr"), [("silver", "hr"), ("gold", "hr")])
        self.assertEqual(nv.parse_targets("a", "x, y,x"), [("a", "x"), ("a", "y")])
        self.assertEqual(nv.parse_targets("", ""), [])

    def test_name_check_accepts_lists(self):
        self.assertEqual(nv.target_name_error("silver, gold", "hr, finance"), "")
        self.assertIn("autofilled", nv.target_name_error("silver", "hr, first.last@example.com"))
        self.assertIn("max", nv.target_name_error(",".join(f"c{i}" for i in range(6)), ",".join(f"s{i}" for i in range(5))))

    def test_tables_found_across_targets(self):
        c = nv.catalog_validate(self.static, "silver, gold", "hr", self._uc)
        self.assertIn(c["status"], (nv.PASS, nv.INFO))
        self.assertIn("silver.hr, gold.hr", c["detail"])
        c = nv.catalog_validate(self.static, "silver", "hr", self._uc)
        self.assertEqual(c["status"], nv.FAIL)
        self.assertEqual(len(c["items"]), 1)
        self.assertTrue(c["items"][0].lower().startswith("silver.hr.departments"), c["items"])

    def test_missing_everywhere_lists_searched_targets(self):
        c = nv.catalog_validate(self.static, "bronze, gold", "hr", self._uc)
        self.assertEqual(c["status"], nv.FAIL)
        self.assertEqual(len(c["items"]), 1)
        self.assertTrue(c["items"][0].lower().startswith("employees (not in bronze.hr, gold.hr)"), c["items"])

    def test_table_map_only_for_several_targets(self):
        self.assertEqual(nv.harness_table_map(self.static, "silver", "hr", self._uc), {})
        m = nv.harness_table_map(self.static, "silver, gold", "hr", self._uc)
        self.assertEqual(m, {"employees": "`silver`.`hr`.`employees`", "departments": "`gold`.`hr`.`departments`"})
        self.assertEqual(nv.harness_params(self.static, "silver, gold", "hr", {"DepartmentId": 1})["catalog"], "silver")

    @unittest.skipUnless(importlib.util.find_spec("pyspark"), "pyspark not installed")
    def test_harness_redirects_table_reads(self):
        reads, exits = [], []

        class _Reader:
            def table(self, name):
                reads.append(name)

        class _Spark:
            read = _Reader()

            def table(self, name):
                reads.append(name)

        class _Nb:
            def exit(self, value=None):
                exits.append(value)
                raise SystemExit

        dbutils = MagicMock()
        dbutils.notebook = _Nb()
        code = ('catalog, schema = "silver", "hr"\n'
                'spark.table(f"{catalog}.{schema}.Departments")\n'
                'spark.read.table("silver.hr.other")\n')
        h = nv.build_harness("x", code, table_map={"departments": "`gold`.`hr`.`departments`"})
        with self.assertRaises(SystemExit):
            exec(compile(h, "harness", "exec"), {"spark": _Spark(), "dbutils": dbutils})
        self.assertEqual(reads, ["`gold`.`hr`.`departments`", "silver.hr.other"])
        self.assertEqual(json.loads(exits[0])["redirected"], ["departments"])


class TestExecutionCheck(unittest.TestCase):
    def test_harness_compiles_and_embeds_code_safely(self):
        h = nv.build_harness("x", 'print("""quotes \' and \\" """)\n')
        compile(h, "harness", "exec")
        self.assertIn("dbutils.notebook.exit", h)
        self.assertIn("saveAsTable", h)            # writes are patched out

    def test_harness_params_use_values_then_defaults(self):
        static = nv.static_validate("p", "stored_procedure", PROC, GOOD_NB)
        self.assertEqual(nv.missing_param_values(static, {}), ["DepartmentId"])
        p = nv.harness_params(static, "silver", "hr", {"@DepartmentId": 7})
        self.assertEqual(p, {"catalog": "silver", "schema": "hr", "DepartmentId": "7", "MinSalary": "0"})

    def test_source_statement_is_parameterised(self):
        static = nv.static_validate("p", "stored_procedure", PROC, GOOD_NB)
        sql, args = nv.source_exec_statement("dbo.sp_GetEmployeeDetails", "stored_procedure", static,
                                             {"DepartmentId": "7"})
        self.assertEqual(sql, "EXEC [dbo].[sp_GetEmployeeDetails] @DepartmentId = ?")
        self.assertEqual(args, ["7"])
        self.assertEqual(nv.source_exec_statement("dbo.v", "view", static, {})[0], "SELECT * FROM [dbo].[v]")

    def test_compare_uses_reconciliation_thresholds(self):
        src = nv.profile_rows(["Id", "Amt", "Name"], [(1, 10.0, "a"), (2, 20.5, "b")])
        self.assertEqual(src["sums"], {"Id": 3.0, "Amt": 30.5})
        same = {"executed": True, "row_count": 2, "columns": ["id", "amt", "name"], "sums": {"id": 3.0, "amt": 30.5}}
        self.assertEqual(nv.compare_profiles(src, same)["status"], nv.PASS)
        off = dict(same, row_count=3, sums={"id": 3.0, "amt": 99.0})
        res = nv.compare_profiles(src, off)
        self.assertEqual(res["status"], nv.FAIL)
        self.assertEqual({c["id"]: c["status"] for c in res["checks"]}["exec_sums"], nv.FAIL)
        self.assertEqual(nv.compare_profiles(src, {"executed": False, "error": "boom"})["status"], nv.FAIL)

    def test_compare_handles_missing_row_counts(self):
        """Regression: a run without a result DataFrame used to crash with
        "unsupported format string passed to NoneType.__format__"."""
        src = nv.profile_rows(["Id"], [(1,), (2,)])
        no_df = {"executed": True, "error": "Notebook ran but produced no DataFrame to compare."}
        res = nv.compare_profiles(src, no_df)
        self.assertEqual(res["status"], nv.FAIL)
        self.assertIn("no DataFrame", res["checks"][-1]["detail"])
        tgt = {"executed": True, "row_count": 2, "columns": ["id"], "sums": {"id": 3.0}}
        res = nv.compare_profiles({"error": "source unavailable"}, tgt)
        # not compared is a WARN (never shown as PASS), not a failure of the notebook
        self.assertEqual(res["checks"][-1]["status"], nv.WARN)
        self.assertIn("NOT COMPARED", res["checks"][-1]["detail"])
        self.assertEqual(res["status"], nv.WARN)

    def test_parse_harness_output_rejects_non_result(self):
        for raw in ("0", "", None, "[1, 2]", '{"other": 1}'):
            d = nv.parse_harness_output(raw)
            self.assertFalse(d["executed"], raw)
            self.assertIn("did not return its result", d["error"])
        self.assertTrue(nv.parse_harness_output('{"executed": true, "row_count": 1}')["executed"])

    @unittest.skipUnless(importlib.util.find_spec("pyspark"), "pyspark not installed")
    def test_harness_survives_notebook_exit_in_converted_code(self):
        """dbutils.notebook.exit() inside the converted code ends that code, not the harness."""
        exits = []

        class _Nb:
            def exit(self, value=None):
                exits.append(value)
                raise SystemExit

        dbutils = MagicMock()
        dbutils.notebook = _Nb()
        h = nv.build_harness("x", 'x = 1\ndbutils.notebook.exit("done")\nraise RuntimeError("not reached")\n')
        with self.assertRaises(SystemExit):
            exec(compile(h, "harness", "exec"), {"spark": MagicMock(), "dbutils": dbutils})
        self.assertEqual(len(exits), 1)
        out = json.loads(exits[0])
        self.assertTrue(out["executed"])
        self.assertIn("no DataFrame", out["error"])

    @unittest.skipUnless(importlib.util.find_spec("pyspark"), "pyspark not installed")
    def test_harness_finds_spark_connect_dataframes(self):
        """Serverless DataFrames are not pyspark.sql.DataFrame instances; the harness
        must still pick up result_df instead of reporting "no DataFrame"."""
        exits = []

        class _Nb:
            def exit(self, value=None):
                exits.append(value)
                raise SystemExit

        class DataFrame:  # stands in for pyspark.sql.connect.dataframe.DataFrame
            columns = ["id"]
            dtypes = [("id", "int")]

            def agg(self, *a, **k):
                raise RuntimeError("agg reached")

        dbutils = MagicMock()
        dbutils.notebook = _Nb()
        h = nv.build_harness("x", "result_df = make_df()\n")
        with self.assertRaises(SystemExit):
            exec(compile(h, "harness", "exec"), {"spark": MagicMock(), "dbutils": dbutils,
                                                  "__builtins__": dict(__builtins__ if isinstance(__builtins__, dict)
                                                                       else vars(__builtins__), make_df=DataFrame)})
        out = json.loads(exits[0])
        self.assertNotIn("no DataFrame", out.get("error") or "")
        self.assertIn("agg reached", out.get("error") or "")

    def test_target_name_error(self):
        self.assertEqual(nv.target_name_error("", ""), "")
        self.assertEqual(nv.target_name_error("silver", "hr"), "")
        self.assertIn("autofilled", nv.target_name_error("", "first.last@example.com"))
        self.assertIn("Catalog", nv.target_name_error("my catalog", "hr"))
        self.assertIn("both", nv.target_name_error("", "hr"))

    def test_ai_review_parsing(self):
        r = nv.parse_ai_review('noise {"verdict":"warn","summary":"s","issues":[{"severity":"warn","issue":"i","fix":"f"}]}')
        self.assertEqual((r["status"], r["summary"], len(r["issues"])), (nv.WARN, "s", 1))
        # no verdict (empty, cut off while reasoning, raw content blocks) -> SKIP, never shown raw
        for bad in ("not json", "", "[{'type': 'reasoning', 'summary': [{'text': 'thinking'}]}]"):
            r = nv.parse_ai_review(bad)
            self.assertEqual(r["status"], nv.SKIP, bad)
            self.assertTrue(r.get("no_verdict"))
            self.assertNotIn("reasoning", r["summary"])


USER = {"email": "a@t.com", "role": "Admin", "display_name": "A"}


class TestValidateRoutes(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import app as flask_app
        cls.app = flask_app.app
        cls.app.config["TESTING"] = True

    def _post(self, url, body):
        return self.app.test_client().post(url, data=json.dumps(body), content_type="application/json")

    @patch("routes.validate.log_action")
    @patch("routes.auth.get_current_user", return_value=USER)
    def test_validate_returns_per_object_results(self, _u, _log):
        resp = self._post("/api/v1/notebooks/validate", {"objects": [
            {"name": "good", "object_type": "stored_procedure", "code": GOOD_NB, "source_sql": PROC},
            {"name": "broken", "object_type": "view", "code": "x = (", "source_sql": "CREATE VIEW v AS SELECT 1 AS a"},
        ]})
        d = resp.get_json()
        self.assertTrue(d["success"])
        self.assertEqual([r["status"] for r in d["results"]], [nv.PASS, nv.FAIL])
        self.assertEqual(d["summary"], {"pass": 1, "warn": 0, "fail": 1})

    @patch("routes.auth.get_current_user", return_value=USER)
    def test_validate_requires_objects(self, _u):
        self.assertEqual(self._post("/api/v1/notebooks/validate", {"objects": []}).status_code, 400)

    @patch("routes.auth.get_current_user", return_value=USER)
    def test_execute_skips_writing_objects(self, _u):
        sql = "CREATE PROCEDURE dbo.p AS BEGIN DELETE FROM dbo.T END"
        d = self._post("/api/v1/notebooks/validate/execute",
                       {"name": "p", "object_type": "stored_procedure", "source_sql": sql,
                        "code": "spark.sql('DELETE FROM main.default.T')"}).get_json()
        self.assertTrue(d["skipped"])

    @patch("routes.auth.get_current_user", return_value=USER)
    def test_execute_asks_for_params_without_defaults(self, _u):
        d = self._post("/api/v1/notebooks/validate/execute",
                       {"name": "p", "object_type": "stored_procedure", "source_sql": PROC, "code": GOOD_NB}).get_json()
        self.assertTrue(d["skipped"])
        self.assertEqual(d["needs_params"], ["DepartmentId"])

    @patch("routes.auth.get_current_user", return_value=USER)
    def test_invalid_validation_target_is_rejected(self, _u):
        body = {"name": "p", "object_type": "view", "code": GOOD_NB, "source_sql": PROC,
                "catalog": "", "schema": "first.last@example.com"}
        r = self._post("/api/v1/notebooks/validate/execute", body)
        self.assertEqual(r.status_code, 400)
        self.assertIn("autofilled", r.get_json()["error"])
        r = self._post("/api/v1/notebooks/validate", {"objects": [body], "catalog": "", "schema": "first.last@example.com"})
        self.assertEqual(r.status_code, 400)

    @patch("routes.validate.log_action")
    @patch("routes.validate._profile_source", return_value=({"row_count": 2, "columns": ["a"], "sums": {}}, ""))
    @patch("routes.auth.get_current_user", return_value=USER)
    def test_execute_then_status_round_trip(self, _u, _src, _log):
        conn = MagicMock()
        conn.upload_notebook.return_value = {"success": True}
        conn.run_notebook.return_value = {"success": True, "run_id": 42, "run_url": "u"}
        conn.get_run_status.return_value = {"success": True, "life_cycle": "TERMINATED"}
        conn.get_run_output.return_value = {"notebook_result": json.dumps(
            {"executed": True, "row_count": 2, "columns": ["a"], "sums": {}, "result_source": "result_df"})}
        with patch("routes.validate._connector", return_value=conn):
            d = self._post("/api/v1/notebooks/validate/execute",
                           {"name": "p", "object_type": "stored_procedure", "source_sql": PROC, "code": GOOD_NB,
                            "params": {"DepartmentId": "3"}, "catalog": "silver", "schema": "hr",
                            "workspace_path": "/Shared/Migrations"}).get_json()
            self.assertEqual(d["run_id"], 42)
            self.assertTrue(d["harness_path"].startswith("/Shared/Migrations/_validation/p__validate_"))
            folder = conn.upload_notebook.call_args.kwargs["path"]
            self.assertEqual(folder, "/Shared/Migrations/_validation")
            self.assertEqual(conn.run_notebook.call_args[0][1]["catalog"], "silver")

            s = self._post("/api/v1/notebooks/validate/execute/status",
                           {"run_id": 42, "harness_path": d["harness_path"],
                            "source_profile": d["source_profile"]}).get_json()
        self.assertTrue(s["done"])
        self.assertEqual(s["status"], nv.PASS)
        conn.delete_notebook.assert_called_once_with(d["harness_path"])

    @patch("routes.auth.get_current_user", return_value=USER)
    def test_status_refuses_paths_outside_validation_folder(self, _u):
        r = self._post("/api/v1/notebooks/validate/execute/status",
                       {"run_id": 1, "harness_path": "/Shared/Migrations/RealNotebook"})
        self.assertEqual(r.status_code, 400)


if __name__ == "__main__":
    unittest.main()
