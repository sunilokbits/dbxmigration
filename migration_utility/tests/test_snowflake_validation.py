"""Snowflake sources: parsing, rule-based conversion, validation and Fix with AI."""

import glob
import os
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import re
import logic_compare as lc
import notebook_validator as nv
import snowflake_connector
import snowflake_converter as sfc

HERE = os.path.dirname(os.path.abspath(__file__))
FIX = os.path.join(HERE, "fixtures", "snowflake")


def _fixture(name):
    with open(os.path.join(FIX, name + ".sql"), encoding="utf-8") as fh:
        return fh.read()


def _otype(base):
    return "view" if base.startswith("vw") else "udf" if base.startswith("fn") else "stored_procedure"


ALL = sorted(os.path.basename(p)[:-4] for p in glob.glob(os.path.join(FIX, "*.sql")))


class TestDialectAndParsing(unittest.TestCase):
    def test_detect_dialect(self):
        self.assertEqual(nv.detect_dialect(_fixture("sp_simple_03_total_open_claim_amount")), "snowflake")
        self.assertEqual(nv.detect_dialect("CREATE PROCEDURE dbo.p @x INT AS SELECT GETDATE()"), "tsql")
        self.assertEqual(nv.detect_dialect("SELECT 1", "snowflake"), "snowflake")

    def test_snowflake_params_and_tables(self):
        src = nv.parse_source_sql(_fixture("fn_complex_03_customer_risk_profile"), "udf")
        self.assertEqual([p["name"].upper() for p in src["params"]], ["CUST_ID"])
        self.assertTrue(src["returns_table"])
        self.assertIn("RISK_BAND", [c.upper() for c in src["output_columns"]])
        keys = {nv._table_key(t) for t in src["tables"]}
        self.assertTrue({"customers", "claims", "fraudalerts"} <= keys, keys)
        self.assertNotIn("custid", keys)

    def test_every_fixture_parses_for_logic_compare(self):
        for b in ALL:
            if re.search(r"\bLANGUAGE\s+PYTHON\b", _fixture(b), re.I):
                continue                                   # Python UDF: no SQL statements
            p = lc.source_profile(_fixture(b), dialect="snowflake")
            self.assertGreaterEqual(p["statements"], 1, b)
            self.assertEqual(p["unparsed"], 0, b)

    def test_connector_rebuilds_full_ddl(self):
        ddl = snowflake_connector.snowflake_object_ddl(
            "PROCEDURE", "ECOM", "P1", "BEGIN RETURN 1; END", "(X NUMBER)", "NUMBER", "SQL", "INSURANCE")
        self.assertIn("CREATE OR REPLACE PROCEDURE INSURANCE.ECOM.P1(X NUMBER)", ddl)
        self.assertIn("$$\nBEGIN RETURN 1; END\n$$", ddl)
        src = nv.parse_source_sql(ddl, "stored_procedure")
        self.assertEqual([p["name"].upper() for p in src["params"]], ["X"])
        self.assertEqual(snowflake_connector.snowflake_object_ddl("VIEW", "s", "v", "CREATE VIEW v AS SELECT 1"),
                         "CREATE VIEW v AS SELECT 1")


class TestRuleBasedConversion(unittest.TestCase):
    def test_every_fixture_converts_and_validates(self):
        for b in ALL:
            sql = _fixture(b)
            code, notes = sfc.convert_snowflake_object(b.upper(), _otype(b), sql)
            compile(code, b, "exec")
            r = nv.static_validate(b.upper(), _otype(b), sql, code, source_type="snowflake")
            self.assertNotEqual(r["status"], nv.FAIL,
                                (b, [c for c in r["checks"] if c["status"] == nv.FAIL]))
            self.assertNotIn("INSURANCE.ECOM", code.upper(), b)

    def test_view_creates_the_view(self):
        code, _ = sfc.convert_snowflake_object("VW_POLICY_RENEWAL_PIPELINE", "view",
                                               _fixture("vw_policy_renewal_pipeline"))
        self.assertIn("CREATE OR REPLACE VIEW {catalog}.{schema}.VW_POLICY_RENEWAL_PIPELINE", code)
        self.assertIn("result_df = spark.sql(view_sql)", code)

    def test_parameters_are_bound_not_formatted(self):
        code, _ = sfc.convert_snowflake_object("SP_MEDIUM_01", "stored_procedure",
                                               _fixture("sp_medium_01_customer_summary"))
        self.assertIn('args={"cust_id": cust_id}', code)
        self.assertIn('dbutils.widgets.text("CUST_ID"', code.replace("cust_id\"", "CUST_ID\""))

    def test_table_function_uses_declared_column_names(self):
        code, _ = sfc.convert_snowflake_object("FN_COMPLEX_03", "udf",
                                               _fixture("fn_complex_03_customer_risk_profile"))
        self.assertIn("AS risk_band", code)
        self.assertIn('catalog="main", schema="default"', code)

    def test_separate_codes_route_snowflake_objects(self):
        from sp_converter import get_separate_pyspark_codes
        sql = _fixture("vw_agent_performance")
        conv = get_separate_pyspark_codes(["VW_AGENT_PERFORMANCE"],
                                          {"VW_AGENT_PERFORMANCE": {"type": "view", "code": sql,
                                                                    "source_type": "snowflake"}})
        self.assertTrue(conv["success"])
        self.assertIn("CREATE OR REPLACE VIEW", conv["files"][0]["code"])


class TestValidatorStrength(unittest.TestCase):
    SRC = _fixture("fn_complex_03_customer_risk_profile")

    def _check(self, code, cid):
        r = nv.static_validate("FN_COMPLEX_03", "udf", self.SRC, code, source_type="snowflake")
        return next(c for c in r["checks"] if c["id"] == cid)

    def test_unbound_snowflake_marker_is_flagged(self):
        code = 'def f(cust_id):\n    return spark.sql(f"SELECT * FROM {catalog}.{schema}.claims WHERE customer_id = :CUST_ID")\n'
        self.assertEqual(self._check(code, "tsql")["status"], nv.WARN)

    def test_bound_spark_marker_is_not_flagged(self):
        code = ('def f(cust_id, catalog="main", schema="default"):\n'
                '    return spark.sql(f"SELECT * FROM {catalog}.{schema}.claims WHERE customer_id = :cust_id",'
                ' args={"cust_id": cust_id})\n')
        self.assertEqual(self._check(code, "tsql")["status"], nv.PASS)

    def test_source_database_prefix_fails(self):
        code = 'result_df = spark.sql("SELECT * FROM INSURANCE.ECOM.CLAIMS")\n'
        r = nv.static_validate("FN_COMPLEX_03", "udf", self.SRC, code, source_type="snowflake")
        self.assertEqual(r["status"], nv.FAIL)

    def test_string_variable_sql_is_analysed(self):
        an = nv.analyze_pyspark('q = f"SELECT a FROM {catalog}.{schema}.t"\ndf = spark.sql(q)\n')
        self.assertTrue(any("FROM" in s for s in an["sql_strings"]))

    def test_fstring_fragments_are_not_separate_strings(self):
        an = nv.analyze_pyspark('x = f"SELECT p.a FROM {catalog}.{schema}.t AS p WHERE p.b = 1"\n')
        self.assertEqual(len(an["strings"]), 1)


class TestCatalogLookup(unittest.TestCase):
    def test_normalized_names_match_and_real_names_are_shown(self):
        static = nv.static_validate("FN_COMPLEX_03", "udf", _fixture("fn_complex_03_customer_risk_profile"),
                                    sfc.convert_snowflake_object("FN_COMPLEX_03", "udf",
                                                                 _fixture("fn_complex_03_customer_risk_profile"))[0],
                                    source_type="snowflake")

        def q(sql):
            if "system.information_schema" in sql:
                return [{"c": "gold", "s": "ecom", "t": "claims"}]
            return [{"s": "snowflake", "t": t, "c": "x"} for t in ("customers", "fraud_alerts")]

        c = nv.catalog_validate(static, "dbx_silver", "snowflake", q)
        self.assertEqual(c["status"], nv.FAIL)
        joined = " ".join(c["items"]).lower()
        self.assertIn("claims", joined)
        self.assertNotIn("fraudalerts", joined)      # found as fraud_alerts (normalized match)


class TestAiFix(unittest.TestCase):
    def test_fix_keeps_better_code_and_reports_rounds(self):
        import ai_converter as ac
        sql = _fixture("vw_policy_renewal_pipeline")
        bad = 'result_df = spark.table("x")\nresult_df.createOrReplaceTempView("VW_POLICY_RENEWAL_PIPELINE")\n'
        good, _ = sfc.convert_snowflake_object("VW_POLICY_RENEWAL_PIPELINE", "view", sql)
        with patch("ai_converter._invoke_chat", return_value=(f"```python\n{good}\n```", {"usage": {}})) as m:
            r = ac.ai_fix("VW_POLICY_RENEWAL_PIPELINE", "view", sql, bad, ["View created: temp view only"],
                          model="m", source_type="snowflake")
        self.assertTrue(r["success"])
        self.assertTrue(r["changed"])
        self.assertEqual(r["remaining_issues"], [])
        self.assertEqual(m.call_count, 1)
        self.assertIn("SNOWFLAKE SOURCE", m.call_args[0][0]["messages"][0]["content"])

    def test_fix_never_returns_worse_code(self):
        import ai_converter as ac
        sql = _fixture("vw_policy_renewal_pipeline")
        good, _ = sfc.convert_snowflake_object("VW_POLICY_RENEWAL_PIPELINE", "view", sql)
        with patch("ai_converter._invoke_chat", return_value=("```python\ndef (:\n```", {"usage": {}})):
            r = ac.ai_fix("VW_POLICY_RENEWAL_PIPELINE", "view", sql, good, ["AI review: x"], model="m",
                          source_type="snowflake")
        self.assertFalse(r["changed"])
        self.assertEqual(r["pyspark_code"], good)

    def test_ai_convert_safety_net_creates_view(self):
        import ai_converter as ac
        sql = _fixture("vw_agent_performance")
        reply = '```python\ncatalog = "main"\nschema = "default"\nresult_df = spark.table(f"{catalog}.{schema}.agents")\n```'
        with patch("ai_converter._invoke_chat", return_value=(reply, {"usage": {}})):
            r = ac.ai_convert("VW_AGENT_PERFORMANCE", "view", sql, model="m", source_type="snowflake")
        self.assertIn("CREATE OR REPLACE VIEW", r["pyspark_code"])
        self.assertEqual(r["dialect"], "snowflake")


class TestRunAndCompareSnowflake(unittest.TestCase):
    def test_statements(self):
        st = {"params": [{"name": "CUST_ID"}], "source_object": "INSURANCE.ECOM.FN", "returns_table": True}
        self.assertEqual(nv.source_exec_statement("FN", "udf", st, {"cust_id": 5}, dialect="snowflake"),
                         ("SELECT * FROM TABLE(INSURANCE.ECOM.FN(%s))", [5]))
        st = {"params": [], "source_object": "VW"}
        self.assertEqual(nv.source_exec_statement("VW", "view", st, {}, dialect="snowflake", database="DB", schema="S"),
                         ("SELECT * FROM DB.S.VW", []))
        st = {"params": [{"name": "X"}], "source_object": "DB.S.P"}
        self.assertEqual(nv.source_exec_statement("P", "stored_procedure", st, {}, dialect="snowflake")[0], None)

    def test_scalar_profile_compare(self):
        a = nv.profile_rows(["RESULT"], [(12.5,)], scalar=True)
        self.assertTrue(a["scalar"])


if __name__ == "__main__":
    unittest.main()
