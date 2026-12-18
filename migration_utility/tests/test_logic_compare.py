"""Source-vs-target logic comparison (logic_compare.py) and AI-convert clean-up."""

import os
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import logic_compare as lc
import notebook_validator as nv

HERE = os.path.dirname(os.path.abspath(__file__))
with open(os.path.join(HERE, "fixtures", "vw_customer_order_summary.py"), encoding="utf-8") as fh:
    GOOD_VIEW_NB = fh.read()


def _src():
    from stored_procedures import ALL_OBJECTS
    return ALL_OBJECTS["VW_CustomerOrderSummary"]["code"]


def _by_dim(res):
    return {m["dimension"]: m for m in res["matrix"]}


class TestSourceProfile(unittest.TestCase):
    def test_view_profile(self):
        p = lc.source_profile(_src())
        self.assertEqual(p["statements"], 1)
        self.assertEqual(dict(p["joins"]), {"inner": 2})
        self.assertIn("avg(ordertotal)", p["aggs"])
        self.assertIn("count_distinct(orderid)", p["aggs"])
        self.assertEqual(p["group_by"], {"customerid"})
        self.assertEqual(p["windows"], {"rank"})
        self.assertTrue({"cancelled", "fraud"} <= p["filter_lits"])
        self.assertTrue({"platinum", "churned"} <= p["case_lits"])

    def test_procedure_control_flow_is_stripped(self):
        sql = """CREATE PROCEDURE dbo.p @Region NVARCHAR(10) = 'EU' AS
        BEGIN
            SET NOCOUNT ON;
            BEGIN TRY
                BEGIN TRANSACTION
                IF EXISTS (SELECT 1 FROM dbo.Sales WHERE Region = @Region)
                BEGIN
                    SELECT TOP 10 s.Region, SUM(s.Amount) AS Total
                    FROM dbo.Sales s LEFT JOIN dbo.Stores st ON s.StoreId = st.StoreId
                    WHERE s.Region = @Region
                    GROUP BY s.Region
                    ORDER BY Total DESC
                END
                ELSE
                    SELECT 'none' AS Region
                COMMIT
            END TRY
            BEGIN CATCH
                ROLLBACK; THROW;
            END CATCH
        END"""
        p = lc.source_profile(sql)
        self.assertGreaterEqual(p["statements"], 2)
        self.assertEqual(p["joins"]["left"], 1)
        self.assertIn("sum(amount)", p["aggs"])
        self.assertEqual(p["limit"], "10")
        self.assertEqual(p["group_by"], {"region"})


class TestCompare(unittest.TestCase):
    def test_faithful_conversion_matches_every_dimension(self):
        res = lc.compare_logic(_src(), GOOD_VIEW_NB)
        self.assertEqual({m["status"] for m in res["matrix"]}, {lc.PASS})
        self.assertEqual(len(res["matrix"]), 6)
        self.assertEqual(res["checks"][0]["id"], "logic")

    def test_logic_drift_is_reported(self):
        bad = (GOOD_VIEW_NB
               .replace('orders.filter(~F.col("Status").isin("CANCELLED", "FRAUD"))', "orders")
               .replace('F.avg("OrderTotal")', 'F.max("OrderTotal")')
               .replace('"At Risk"', '"Risk"')
               .replace('.join(order_stats.alias("os"), F.col("c.CustomerID") == F.col("os.CustomerID"))',
                        '.join(order_stats.alias("os"), F.col("c.CustomerID") == F.col("os.CustomerID"), "left")'))
        d = _by_dim(lc.compare_logic(_src(), bad))
        self.assertEqual(d["Filters (WHERE/HAVING)"]["status"], lc.FAIL)
        self.assertIn("status", d["Filters (WHERE/HAVING)"]["detail"])
        self.assertEqual(d["Aggregations"]["status"], lc.FAIL)
        self.assertIn("avg(ordertotal)", d["Aggregations"]["detail"])
        self.assertEqual(d["CASE / IIF values"]["status"], lc.WARN)
        self.assertEqual(d["Joins"]["status"], lc.WARN)          # inner became left

    def test_left_join_turned_inner_fails(self):
        sql = "CREATE VIEW v AS SELECT a.Id, b.Name FROM dbo.A a LEFT JOIN dbo.B b ON a.Id = b.Id"
        nb = 'a = spark.table("A")\nb = spark.table("B")\nresult_df = a.join(b, "Id").select("Id", "Name")\n'
        d = _by_dim(lc.compare_logic(sql, nb))
        self.assertEqual(d["Joins"]["status"], lc.FAIL)
        nb_ok = nb.replace('a.join(b, "Id")', 'a.join(b, "Id", "left")')
        self.assertEqual(_by_dim(lc.compare_logic(sql, nb_ok))["Joins"]["status"], lc.PASS)

    def test_union_vs_union_all(self):
        sql = "CREATE VIEW v AS SELECT Id FROM dbo.A UNION SELECT Id FROM dbo.B"
        nb = 'result_df = spark.table("A").select("Id").union(spark.table("B").select("Id"))\n'
        self.assertEqual(_by_dim(lc.compare_logic(sql, nb))["Set operations"]["status"], lc.WARN)
        nb_ok = nb.rstrip("\n") + ".distinct()\n"
        self.assertEqual(_by_dim(lc.compare_logic(sql, nb_ok))["Set operations"]["status"], lc.PASS)

    def test_derived_group_key_and_spark_sql(self):
        sql = ("CREATE VIEW v AS SELECT YEAR(SaleDate) AS Y, SUM(Amount) AS T FROM dbo.Sales "
               "WHERE Region = 'EU' GROUP BY YEAR(SaleDate)")
        nb = ('s = spark.table("Sales")\nresult_df = (s.filter(F.col("Region") == "EU")\n'
              '  .withColumn("sale_year", F.year("SaleDate")).groupBy("sale_year").agg(F.sum("Amount").alias("T")))\n')
        self.assertEqual({m["status"] for m in lc.compare_logic(sql, nb)["matrix"]}, {lc.PASS})
        nb_sql = 'result_df = spark.sql("SELECT year(SaleDate) AS Y, sum(Amount) AS T FROM x.Sales WHERE Region = \'EU\' GROUP BY year(SaleDate)")\n'
        self.assertEqual({m["status"] for m in lc.compare_logic(sql, nb_sql)["matrix"]}, {lc.PASS})

    def test_top_without_limit_warns(self):
        sql = "CREATE VIEW v AS SELECT TOP 5 Id FROM dbo.A ORDER BY Id"
        d = _by_dim(lc.compare_logic(sql, 'result_df = spark.table("A").select("Id")\n'))
        self.assertEqual(d["TOP / ORDER BY"]["status"], lc.WARN)
        d = _by_dim(lc.compare_logic(sql, 'result_df = spark.table("A").select("Id").orderBy("Id").limit(5)\n'))
        self.assertEqual(d["TOP / ORDER BY"]["status"], lc.PASS)

    def test_scalar_function_without_queries_is_skipped(self):
        sql = "CREATE FUNCTION dbo.f(@x INT) RETURNS INT AS BEGIN RETURN @x * 2 END"
        self.assertEqual(lc.compare_logic(sql, "def f(x):\n    return x * 2\n")["matrix"], [])

    def test_merge_target_via_deltatable_forname_counts_as_referenced(self):
        sql = ("CREATE PROCEDURE dbo.p AS BEGIN MERGE dbo.Seg AS t USING dbo.Src AS s ON t.Id = s.Id "
               "WHEN MATCHED THEN UPDATE SET t.V = s.V; END")
        nb = ('from delta.tables import DeltaTable\nsrc = spark.table("x.y.Src")\n'
              '(DeltaTable.forName(spark, f"{catalog}.{schema}.Seg").alias("t").merge(src.alias("s"), "t.Id = s.Id")'
              '.whenMatchedUpdate(set={"V": "s.V"}).execute())\ncatalog = schema = "x"\n')
        r = nv.static_validate("p", "stored_procedure", sql, nb)
        tables = next(c for c in r["checks"] if c["id"] == "tables")
        self.assertEqual(tables["status"], nv.PASS)
        writes = next(c for c in r["checks"] if c["id"] == "writes")
        self.assertNotIn("UPDATE SET", writes.get("items", []))

    def test_static_validate_includes_logic_matrix(self):
        import snowflake_converter as sfc
        code, note = sfc.ensure_view_created("VW_CustomerOrderSummary", GOOD_VIEW_NB, _src(), "tsql")
        self.assertIn("CREATE OR REPLACE VIEW {catalog}.{schema}.VW_CustomerOrderSummary", code)
        r = nv.static_validate("VW_CustomerOrderSummary", "view", _src(), code)
        self.assertEqual(r["status"], nv.PASS, [c for c in r["checks"] if c["status"] != nv.PASS])
        self.assertEqual(len(r["logic"]), 6)
        self.assertEqual(r["logic_coverage"]["matching"], 6)


    def test_view_that_never_creates_the_view_fails(self):
        r = nv.static_validate("VW_CustomerOrderSummary", "view", _src(), GOOD_VIEW_NB)
        persist = next(c for c in r["checks"] if c["id"] == "persist")
        self.assertEqual(persist["status"], nv.FAIL)
        temp_only = GOOD_VIEW_NB + '\nresult_df.createOrReplaceTempView("VW_CustomerOrderSummary")\n'
        r = nv.static_validate("VW_CustomerOrderSummary", "view", _src(), temp_only)
        self.assertEqual(next(c for c in r["checks"] if c["id"] == "persist")["status"], nv.FAIL)

    def test_create_view_sql_is_not_counted_twice(self):
        """CREATE VIEW v AS <q> plus spark.sql(<q>) is one query for the logic compare."""
        code = ('view_sql = f"""SELECT o.CustomerID, COUNT(*) AS n FROM {catalog}.{schema}.Orders o '
                'LEFT JOIN {catalog}.{schema}.Customers c ON o.CustomerID = c.CustomerID GROUP BY o.CustomerID"""\n'
                'spark.sql(f"CREATE OR REPLACE VIEW {catalog}.{schema}.v AS {view_sql}")\n'
                'result_df = spark.sql(view_sql)\n')
        p = lc.target_profile(code)
        self.assertEqual(dict(p["joins"]), {"left": 1})
        self.assertEqual(p["group_by"], {"customerid"})


class TestAiConvertCleanup(unittest.TestCase):
    def test_tidy_code_removes_boilerplate(self):
        import ai_converter as ac
        code = ("from pyspark.sql import SparkSession, functions as F\nfrom pyspark.sql.types import *\n"
                "spark = SparkSession.builder.getOrCreate()\n\n\n\nx = 1   \n")
        self.assertEqual(ac.tidy_code(code), "from pyspark.sql import functions as F\n\nx = 1\n")

    def test_notes_extraction(self):
        import ai_converter as ac
        self.assertEqual(ac.extract_notes("```python\nx=1\n```\nNotes:\n- check rounding\n- b\n"), ["check rounding", "b"])
        self.assertEqual(ac.extract_notes("```python\nx=1\n```"), [])

    def test_repair_round_runs_on_hard_failures(self):
        import ai_converter as ac
        calls = []
        broken = "```python\nresult_df = spark.table('Orders').select(undefined_thing)\n```"
        fixed = "```python\nresult_df = spark.table('Orders').select('OrderID')\n```"

        def fake(payload, model):
            calls.append(payload)
            return (broken if len(calls) == 1 else fixed), {"usage": {"total_tokens": 10}}
        with patch("ai_converter._invoke_chat", side_effect=fake):
            r = ac.ai_convert("v", "view", "CREATE VIEW v AS SELECT OrderID FROM dbo.Orders", model="m")
        self.assertTrue(r["success"])
        self.assertTrue(r["repaired"])
        self.assertIn("'OrderID'", r["pyspark_code"])
        self.assertEqual(len(calls), 2)
        self.assertIn("Undefined names", calls[1]["messages"][-1]["content"])
        self.assertEqual(r["usage"]["total_tokens"], 20)
        self.assertNotIn("regex", calls[0]["messages"][1]["content"].lower())   # no seed by default

    def test_no_repair_when_clean(self):
        import ai_converter as ac
        with patch("ai_converter._invoke_chat", return_value=(
                "```python\nresult_df = spark.table('Orders').select('OrderID')\n```", {"usage": {}})) as m:
            r = ac.ai_convert("v", "view", "CREATE VIEW v AS SELECT OrderID FROM dbo.Orders", model="m")
        self.assertFalse(r["repaired"])
        self.assertEqual(m.call_count, 1)


if __name__ == "__main__":
    unittest.main()
