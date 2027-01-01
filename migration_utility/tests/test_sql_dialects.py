"""Multi-source validation & conversion: dialect detection, exact function semantics,
the generic (non-T-SQL) converter, false-positive table / write findings and the
"Fix with AI never makes it worse" guard."""
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import sqlglot  # noqa: E402

import ai_converter  # noqa: E402
import logic_compare as lc  # noqa: E402
import notebook_validator as nv  # noqa: E402
import snowflake_converter as sfc  # noqa: E402
import sql_dialects as sd  # noqa: E402

FIX = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures", "snowflake")


def _fixture(name):
    with open(os.path.join(FIX, name + ".sql"), encoding="utf-8") as f:
        return f.read()


def _db(sql, dialect):
    return sd.apply_semantics(sqlglot.parse_one(sql, read=dialect), dialect).sql("databricks")


RS_PROC = """CREATE OR REPLACE PROCEDURE public.sp_order_total(p_customer_id integer, INOUT p_total numeric)
AS $$
DECLARE
  v_cnt integer := 0;
BEGIN
  SELECT COUNT(*) INTO v_cnt FROM public.orders WHERE customer_id = p_customer_id;
  IF v_cnt = 0 THEN
    RAISE EXCEPTION 'no orders for %', p_customer_id;
  ELSIF v_cnt > 100 THEN
    RAISE INFO 'big customer';
  END IF;
  SELECT SUM(amount) INTO p_total FROM public.orders
   WHERE customer_id = p_customer_id AND DATEDIFF(month, order_date, GETDATE()) < 12;
END;
$$ LANGUAGE plpgsql;"""

RS_UDF = ("CREATE OR REPLACE FUNCTION public.f_margin(numeric, numeric) RETURNS numeric STABLE AS $$ "
          "SELECT CASE WHEN $2 = 0 THEN NULL ELSE ($1 - $2) / $2 END $$ LANGUAGE sql;")

ORA_PROC = """CREATE OR REPLACE PROCEDURE hr.raise_sal(p_emp IN NUMBER, p_pct IN NUMBER DEFAULT 5) IS
  v_sal NUMBER(10,2);
BEGIN
  SELECT salary INTO v_sal FROM hr.employees WHERE emp_id = p_emp;
  IF v_sal IS NULL THEN
    RAISE_APPLICATION_ERROR(-20001, 'missing employee');
  END IF;
  UPDATE hr.employees SET salary = NVL(salary, 0) * (1 + p_pct / 100) WHERE emp_id = p_emp;
  COMMIT;
END raise_sal;"""

PG_FUNC = """CREATE OR REPLACE FUNCTION sales.top_customers(p_min numeric)
RETURNS TABLE (customer_id int, total numeric) AS $fn$
BEGIN
  RETURN QUERY SELECT o.customer_id, SUM(o.amount)::numeric FROM sales.orders o
   GROUP BY o.customer_id HAVING SUM(o.amount) >= p_min;
END;
$fn$ LANGUAGE plpgsql;"""


class TestDetection(unittest.TestCase):
    def test_source_type_wins(self):
        self.assertEqual(sd.detect("SELECT 1", "redshift"), "redshift")
        self.assertEqual(sd.detect("SELECT 1", "Oracle"), "oracle")
        self.assertEqual(sd.detect("SELECT 1", "azuresql"), "tsql")

    def test_detect_from_text(self):
        self.assertEqual(sd.detect(RS_PROC), "redshift")
        self.assertEqual(sd.detect(ORA_PROC), "oracle")
        self.assertEqual(sd.detect(PG_FUNC), "postgres")
        self.assertEqual(sd.detect(_fixture("fn_complex_02_claims_analysis")), "snowflake")
        self.assertEqual(sd.detect("CREATE PROCEDURE dbo.p @id INT AS SELECT * FROM [dbo].[t] WHERE id = @id"), "tsql")

    def test_builtin_tsql_objects_stay_tsql(self):
        from stored_procedures import ALL_OBJECTS
        self.assertEqual({sd.detect(v.get("code", "")) for v in ALL_OBJECTS.values()}, {"tsql"})


class TestSemantics(unittest.TestCase):
    def test_div0null_is_zero_not_null(self):
        out = _db("SELECT DIV0NULL(a, b) FROM t", "snowflake")
        # sqlglot 28: IF(b = 0 OR b IS NULL, 0, a / b); 30+: also NULL when a is NULL
        self.assertRegex(out, r"IF\(b = 0 OR b IS NULL, (?:0|IF\(a IS NULL, NULL, 0\)), a / b\)")
        self.assertNotIn("TRY_DIVIDE", out.upper())

    def test_ratio_to_report_nullif(self):
        out = _db("SELECT RATIO_TO_REPORT(x) OVER (PARTITION BY g) FROM t", "snowflake")
        self.assertIn("x / NULLIF(SUM(x) OVER (PARTITION BY g), 0)", out)
        self.assertNotIn("COALESCE", out.upper())

    def test_datediff_counts_boundaries(self):
        self.assertIn("(YEAR(b) - YEAR(a))", _db("SELECT DATEDIFF('year', a, b) FROM t", "snowflake"))
        self.assertIn("(YEAR(b) - YEAR(a)) * 12 + MONTH(b) - MONTH(a)", _db("SELECT DATEDIFF(month, a, b) FROM t", "tsql"))
        self.assertIn("QUARTER(b) - QUARTER(a)", _db("SELECT DATEDIFF(quarter, a, b) FROM t", "redshift"))
        self.assertIn("DATEDIFF(CAST(b AS DATE), CAST(a AS DATE))", _db("SELECT DATEDIFF(day, a, b) FROM t", "snowflake"))
        self.assertIn("DATE_TRUNC('MINUTE', b)", _db("SELECT DATEDIFF(mi, a, b) FROM t", "tsql"))
        self.assertIn("MONTH(b) - MONTH(a)", _db("SELECT DATE_DIFF(b, a, MONTH) FROM t", "bigquery"))

    def test_tsql_len_ignores_trailing_spaces(self):
        self.assertIn("RTRIM(", _db("SELECT LEN(n) FROM t", "tsql").upper())

    def test_semantic_findings(self):
        src = _fixture("fn_complex_02_claims_analysis")
        bad = sd.semantic_findings(src, "snowflake", 'spark.sql("SELECT try_divide(a, b) FROM t")')
        self.assertTrue(any(s == "fail" and "DIV0NULL" in m for s, m in bad))
        ratio = sd.semantic_findings(src, "snowflake", 'spark.sql("SELECT x / SUM(x) OVER () FROM t")')
        self.assertTrue(any("RATIO_TO_REPORT" in m for _, m in ratio))
        self.assertEqual(sd.semantic_findings(src, "snowflake", "x / NULLIF(SUM(x) OVER (), 0)"), [])

    def test_ai_prompt_has_exact_rules(self):
        p = ai_converter.system_prompt("snowflake")
        self.assertNotIn("DIV0NULL -> try_divide", p)
        self.assertIn("NOT try_divide", p)
        self.assertIn("NULLIF(SUM(x) OVER (w), 0)", p)
        self.assertIn("Never add sort keys", ai_converter.system_prompt("tsql"))
        self.assertIn("Redshift object", ai_converter.system_prompt("redshift"))


class TestConverter(unittest.TestCase):
    def _ok(self, name, otype, sql, dialect):
        code, notes = sfc.convert_sql_object(name, otype, sql, dialect)
        compile(code, name, "exec")
        self.assertNotIn("TODO(manual)", code, notes)
        res = nv.static_validate(name, otype, sql, code, source_type=dialect)
        fails = [c for c in res["checks"] if c["status"] == "fail"]
        self.assertEqual(fails, [], fails)
        return code, res

    def test_snowflake_claims_analysis(self):
        code, res = self._ok("ECOM.FN_COMPLEX_02_CLAIMS_ANALYSIS", "udf",
                             _fixture("fn_complex_02_claims_analysis"), "snowflake")
        self.assertNotIn("try_divide", code)
        self.assertIn("NULLIF(SUM(total_claimed) OVER (), 0)", code)
        self.assertEqual(res["status"], nv.PASS)

    def test_snowflake_order_by_position_kept(self):
        code, _ = self._ok("ECOM.SP_COMPLEX_02_FLAG_HIGH_RISK_CLAIMS", "stored_procedure",
                           _fixture("sp_complex_02_flag_high_risk_claims"), "snowflake")
        self.assertNotIn("CLAIM_TYPE ASC", code.upper().replace("\n", " "))

    def test_redshift_procedure(self):
        code, _ = self._ok("public.sp_order_total", "stored_procedure", RS_PROC, "redshift")
        self.assertIn("raise ValueError('no orders for %')", code)
        self.assertIn("elif", code)
        self.assertIn("MONTH(CURRENT_TIMESTAMP()) - MONTH(order_date)", code)
        self.assertIn('float(dbutils.widgets.get("p_total"))', code)

    def test_redshift_scalar_udf(self):
        code, _ = self._ok("public.f_margin", "udf", RS_UDF, "redshift")
        self.assertIn("def f_margin(arg1, arg2):", code)
        self.assertIn("F.expr(", code)

    def test_oracle_procedure(self):
        code, _ = self._ok("hr.raise_sal", "stored_procedure", ORA_PROC, "oracle")
        self.assertIn("raise ValueError('missing employee')", code)
        self.assertIn("COALESCE(salary, 0)", code)
        self.assertIn('dbutils.widgets.text("p_pct", "5")', code)

    def test_postgres_return_query(self):
        code, _ = self._ok("sales.top_customers", "udf", PG_FUNC, "postgres")
        self.assertIn("{catalog}.{schema}.orders", code)

    def test_headerless_redshift_view_gets_created(self):
        block = sfc.view_create_block("public.v_recent",
                                      "SELECT customer_id, DATEDIFF(day, created_at, GETDATE()) AS age FROM public.orders",
                                      "redshift")
        text = "\n".join(block)
        self.assertIn("CREATE OR REPLACE VIEW {catalog}.{schema}.v_recent", text)
        self.assertIn("DATEDIFF(CAST(CURRENT_TIMESTAMP() AS DATE), CAST(created_at AS DATE))", text)

    def test_wiring_routes_non_tsql_sources(self):
        import sp_converter
        out = sp_converter.get_separate_pyspark_codes(
            ["public.f_margin"], {"public.f_margin": {"code": RS_UDF, "type": "udf", "source_type": "redshift"}})
        blob = str(out)
        self.assertIn("f_margin", blob)
        self.assertIn("Redshift", blob)


class TestFalsePositives(unittest.TestCase):
    def test_table_refs_skip_ctes_and_extract(self):
        sql = ("WITH c AS (SELECT EXTRACT(YEAR FROM claim_date) AS y, TRIM(BOTH ' ' FROM name) n FROM main.s.claims) "
               "SELECT * FROM c JOIN main.s.policies p ON 1 = 1")
        refs = {r.split(".")[-1].lower() for r in nv.sql_table_refs(sql)}
        self.assertEqual(refs, {"claims", "policies"})

    def test_temp_view_and_function_are_not_writes(self):
        code = ('dbutils.widgets.text("catalog", "main")\ndbutils.widgets.text("schema", "default")\n'
                'catalog = dbutils.widgets.get("catalog")\nschema = dbutils.widgets.get("schema")\n'
                'spark.sql(f"CREATE OR REPLACE TEMP VIEW recent AS SELECT * FROM {catalog}.{schema}.claims")\n'
                'spark.sql("CREATE OR REPLACE TEMPORARY FUNCTION f(x INT) RETURNS INT RETURN x + 1")\n'
                'result_df = spark.sql("SELECT f(id) FROM recent")\n')
        an = nv.analyze_pyspark(code)
        self.assertEqual(an["writes"], [])
        keys = nv._referenced_table_keys(an)
        self.assertIn("claims", keys)
        self.assertNotIn("recent", keys)


class TestLogicCompare(unittest.TestCase):
    def test_redshift_and_oracle_bodies(self):
        self.assertGreaterEqual(lc.source_profile(RS_PROC, "redshift")["statements"], 2)
        self.assertGreaterEqual(lc.source_profile(ORA_PROC, "oracle")["statements"], 2)
        self.assertGreaterEqual(lc.source_profile(PG_FUNC, "postgres")["statements"], 1)

    def test_positional_params_named(self):
        self.assertIn("arg2", lc.prepare_procedural(RS_UDF, "redshift"))


class TestSourceExec(unittest.TestCase):
    def test_redshift_statements(self):
        st = nv.static_validate("public.f_margin", "udf", RS_UDF, "x = 1", source_type="redshift")
        self.assertEqual(nv.source_exec_statement("public.f_margin", "udf", st, {"arg1": 10, "arg2": 4},
                                                  dialect="redshift"),
                         ("SELECT public.f_margin(%s, %s) AS result", [10, 4]))
        self.assertEqual(nv.source_exec_statement("public.v", "view", {"params": []}, {}, dialect="redshift"),
                         ("SELECT * FROM public.v", []))
        # Oracle / Teradata are supported now (tests/test_oracle_teradata.py); others still say so
        self.assertIsNone(nv.source_exec_statement("x.v", "view", {"params": []}, {}, dialect="mysql")[0])


GOOD_SRC = _fixture("fn_complex_02_claims_analysis")


class TestAiFixNeverWorse(unittest.TestCase):
    def setUp(self):
        self.code, _ = sfc.convert_snowflake_object("ECOM.FN_COMPLEX_02_CLAIMS_ANALYSIS", "udf", GOOD_SRC)

    def _reply(self, code):
        return mock.patch.object(ai_converter, "_chat", return_value=(f"```python\n{code}\n```", {"usage": {}}))

    def test_rejects_new_tables(self):
        worse = self.code.replace("{catalog}.{schema}.claims", "{catalog}.{schema}.claims_v2")
        with self._reply(worse):
            r = ai_converter.ai_fix("ECOM.FN_COMPLEX_02_CLAIMS_ANALYSIS", "udf", GOOD_SRC, self.code,
                                    ["AI review: something"], source_type="snowflake", max_rounds=1)
        self.assertTrue(r["success"])
        self.assertFalse(r["changed"])
        self.assertTrue(any("claimsv2" in x or "claims_v2" in x for x in r["rejected"]), r["rejected"])

    def test_rejects_added_writes(self):
        worse = self.code + '\nspark.sql(f"INSERT INTO {catalog}.{schema}.claims SELECT * FROM {catalog}.{schema}.claims")\n'
        with self._reply(worse):
            r = ai_converter.ai_fix("ECOM.FN_COMPLEX_02_CLAIMS_ANALYSIS", "udf", GOOD_SRC, self.code,
                                    ["AI review: something"], source_type="snowflake", max_rounds=1)
        self.assertFalse(r["changed"])
        self.assertTrue(r["rejected"])

    def test_catalog_check_counts(self):
        def extra(res):
            bad = [t for t in res.get("tables", []) if t != "claims"]
            return nv._chk("catalog", "Target tables", nv.FAIL if bad else nv.PASS, "x", bad)
        worse = self.code.replace("FROM {catalog}.{schema}.claims", "FROM {catalog}.{schema}.claim_facts")
        with self._reply(worse):
            r = ai_converter.ai_fix("ECOM.FN_COMPLEX_02_CLAIMS_ANALYSIS", "udf", GOOD_SRC, self.code,
                                    ["AI review: something"], source_type="snowflake", max_rounds=1,
                                    extra_check=extra)
        self.assertFalse(r["changed"])

    def test_accepts_a_real_fix(self):
        broken = self.code.replace("NULLIF(SUM(total_claimed) OVER (), 0)", "SUM(total_claimed) OVER ()")
        broken = re.sub(r"IF\(\s*total_claimed = 0 OR total_claimed IS NULL,\s*(?:0|IF\([^)]*\)),\s*"
                        r"total_approved / total_claimed\s*\)", "try_divide(total_approved, total_claimed)", broken)
        self.assertIn("try_divide", broken)
        before = nv.static_validate("x", "udf", GOOD_SRC, broken, source_type="snowflake")
        self.assertEqual(before["status"], nv.FAIL)
        with self._reply(self.code):
            r = ai_converter.ai_fix("ECOM.FN_COMPLEX_02_CLAIMS_ANALYSIS", "udf", GOOD_SRC, broken, [],
                                    source_type="snowflake", max_rounds=1)
        self.assertTrue(r["changed"])
        self.assertEqual(r["remaining_issues"], [])


if __name__ == "__main__":
    unittest.main()
