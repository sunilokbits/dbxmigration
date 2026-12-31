"""Autopilot helpers: automatic Run & compare parameter values, AVG-as-SUM/COUNT equivalence."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import logic_compare
import notebook_validator as nv

PROC = """CREATE PROCEDURE banking.usp_BranchSummaryByDay @From DATE, @To DATE, @BranchId INT, @Pat NVARCHAR(50)
AS BEGIN
  SELECT b.BranchName, CAST(t.TxnDate AS DATE) AS D, AVG(t.GrossAmount) AS AvgGrossAmount
  FROM banking.Transactions t JOIN banking.Branch b ON b.BranchId = t.BranchId
  WHERE t.TxnDate >= @From AND t.TxnDate < @To AND b.BranchId = @BranchId AND b.BranchName LIKE @Pat
  GROUP BY b.BranchName, CAST(t.TxnDate AS DATE)
END"""


class TestSuggestParams(unittest.TestCase):
    def test_ranges_and_like_filled_equality_left(self):
        static = {"params": nv.parse_source_sql(PROC, "procedure")["params"]}
        s = nv.suggest_param_values(static, PROC)
        self.assertEqual(s["From"]["value"], "1900-01-01")
        self.assertEqual(s["To"]["value"], "2099-12-31")
        self.assertEqual(s["Pat"]["value"], "%")
        self.assertNotIn("BranchId", s)                    # = @BranchId: any guess compares an arbitrary slice

    def test_user_values_and_defaults_win(self):
        static = {"params": [{"name": "From", "type": "DATE", "default": None},
                             {"name": "To", "type": "DATE", "default": "'2026-01-01'"}]}
        self.assertEqual(nv.suggest_param_values(static, PROC, {"@From": "2026-12-01"}), {})

    def test_between(self):
        sql = "CREATE PROCEDURE p @A DATE, @B DATE AS SELECT * FROM t WHERE d BETWEEN @A AND @B"
        s = nv.suggest_param_values({"params": nv.parse_source_sql(sql, "procedure")["params"]}, sql)
        self.assertEqual((s["A"]["value"], s["B"]["value"]), ("1900-01-01", "2099-12-31"))


class TestAvgEquivalence(unittest.TestCase):
    def test_floor_sum_over_count_matches_avg(self):
        self.assertTrue(logic_compare._agg_match("avg(grossamount)", {"sum(grossamount)", "count(grossamount)"}))
        self.assertFalse(logic_compare._agg_match("avg(grossamount)", {"sum(netamount)", "count(*)"}))


if __name__ == "__main__":
    unittest.main()
