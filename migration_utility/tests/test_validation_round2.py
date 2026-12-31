"""Second validation export (10:09): capped source totals reported as FAIL, pipeline audit
columns counted as differences, proxy HTML pages breaking JSON, source query timeouts,
functions creating their own SQL function, unfilled function parameters, speed."""
import json
import os
import re
import sys
from unittest import mock

import notebook_validator as nv

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _read(rel):
    with open(os.path.join(HERE, rel), encoding="utf-8") as f:
        return f.read()


def test_pipeline_audit_columns_are_not_a_difference():
    src = {"row_count": 77, "columns": ["LoanId", "Amount"], "sums": {"Amount": 10.0}}
    tgt = {"executed": True, "row_count": 77, "columns": ["LoanId", "Amount", "__landing_ts", "__batch_id",
                                                            "_rescued_data", "__dq_status"],
           "sums": {"Amount": 10.0, "__batch_id": 5.0}}
    res = nv.compare_profiles(src, tgt)
    cols = [c for c in res["checks"] if c["id"] == "exec_cols"][0]
    assert cols["status"] == nv.PASS and "4 pipeline audit column(s) ignored" in cols["detail"]
    assert res["status"] == nv.PASS


def test_real_extra_columns_still_warn():
    src = {"row_count": 1, "columns": ["a"], "sums": {}}
    tgt = {"executed": True, "row_count": 1, "columns": ["a", "b", "__silver_ts"], "sums": {}}
    cols = [c for c in nv.compare_profiles(src, tgt)["checks"] if c["id"] == "exec_cols"][0]
    assert cols["status"] == nv.WARN and cols["items"] == ["b"]


def test_capped_source_is_not_a_fail():
    src = {"row_count": 100000, "capped": True, "columns": ["a"], "sums": {"a": 1.0}}
    tgt = {"executed": True, "row_count": 1016363, "columns": ["a"], "sums": {"a": 99.0}}
    res = nv.compare_profiles(src, tgt)
    assert res["status"] != nv.FAIL
    assert any(c["id"] == "exec_sums" and c["status"] == nv.INFO for c in res["checks"])


def test_huge_float_totals_tolerate_last_digit_noise():
    src = {"row_count": 2, "columns": ["a"], "sums": {"a": 123456789012.37}}
    tgt = {"executed": True, "row_count": 2, "columns": ["a"], "sums": {"a": 123456789012.3712}}
    assert nv.compare_profiles(src, tgt)["status"] == nv.PASS


class _Cur:
    def __init__(self, meta, agg):
        self.meta, self.agg, self.sql = meta, agg, []

    def execute(self, sql, args=None):
        self.sql.append((sql, args))
        self._last = self.meta if "describe_first_result_set" in sql else [self.agg]

    def fetchall(self):
        return self._last

    def fetchone(self):
        return self._last[0]


def test_views_are_profiled_by_the_source_without_fetching_rows():
    import routes.validate as rv
    cur = _Cur([("CustomerId", "bigint"), ("Name", "nvarchar(100)"), ("IsVip", "bit"), ("Balance", "decimal(18,2)")],
               (1016363, 5.0e11, 1234.5))
    conn = type("Connection", (), {"__module__": "pymssql._pymssql"})()
    prof = rv._aggregate_profile(conn, cur, "SELECT * FROM [banking].[vw_X]", [])
    assert prof == {"row_count": 1016363, "columns": ["CustomerId", "Name", "IsVip", "Balance"],
                    "sums": {"CustomerId": 5.0e11, "Balance": 1234.5}, "capped": False, "exact": True}
    agg_sql = cur.sql[1][0]
    assert agg_sql.startswith("SELECT COUNT_BIG(*) AS __n, SUM(CAST(x.[CustomerId] AS FLOAT))")
    assert "[IsVip]" not in agg_sql and agg_sql.endswith("FROM (SELECT * FROM [banking].[vw_X]) AS x")


def test_table_function_aggregate_binds_args_for_pymssql():
    import routes.validate as rv
    cur = _Cur([("Id", "int")], (3, 6.0))
    conn = type("Connection", (), {"__module__": "pymssql._pymssql"})()
    rv._aggregate_profile(conn, cur, "SELECT * FROM [banking].[fn_X](?, DEFAULT)", ["2024-01-01"])
    desc_sql, desc_args = cur.sql[0]
    assert desc_args == ("SELECT * FROM [banking].[fn_X](NULL, DEFAULT)",) and "%s" in desc_sql
    assert cur.sql[1][0].endswith("FROM (SELECT * FROM [banking].[fn_X](%s, DEFAULT)) AS x")
    assert cur.sql[1][1] == ("2024-01-01",)


def test_source_connection_has_a_long_query_timeout():
    import routes.validate as rv
    seen = {}
    with mock.patch("sql_pool.get_connection", lambda *a, **k: seen.update(k) or object()), \
         mock.patch("config_cache.get_source_password", lambda **k: "x"):
        rv._sqlserver_conn({"server": "s", "database": "d", "username": "u", "source_type": "azuresql"}, "azuresql")
    assert seen["timeout"] == 20 and seen["query_timeout"] >= 120


def test_function_parameters_get_typed_test_values():
    st = {"params": [{"name": "BirthDate", "type": "DATE"}, {"name": "Email", "type": "NVARCHAR(200)"},
                     {"name": "d", "type": "DATETIME2"}, {"name": "Year", "type": "INT"}, {"name": "Amt", "type": "DECIMAL(18,2)"}]}
    out = nv.sample_function_args(st, ["BirthDate", "Email", "d", "Year", "Amt"])
    assert out["BirthDate"]["value"] == "2024-06-15"
    assert out["Email"]["value"] == "john.doe@example.com"
    assert out["d"]["value"].startswith("2024-06-15 ")
    assert out["Year"]["value"] == "2024" and out["Amt"]["value"] == "123.45"


def test_harness_turns_create_function_into_a_temporary_function():
    exits, seen = [], []

    class _Nb:
        def exit(self, value=None):
            exits.append(value)
            raise SystemExit

    dbutils = mock.MagicMock()
    dbutils.notebook = _Nb()
    spark = mock.MagicMock()
    spark.sql = lambda q, *a, **k: seen.append(q)
    code = ('spark.sql("CREATE OR REPLACE FUNCTION dbx_silver.azuresql.fn_Src(x STRING) RETURNS STRING RETURN upper(x)")\n'
            'spark.sql("SELECT `dbx_silver`.`azuresql`.`fn_Src`(\'a\') AS result")\n')
    h = nv.build_harness("banking.fn_Src", code)
    fake = mock.MagicMock()
    fake.DataFrame = type("DataFrame", (), {})
    with mock.patch.dict(sys.modules, {"pyspark": mock.MagicMock(), "pyspark.sql": fake}):
        try:
            exec(compile(h, "harness", "exec"), {"spark": spark, "dbutils": dbutils})
        except SystemExit:
            pass
    assert seen[0].startswith("CREATE OR REPLACE TEMPORARY FUNCTION fn_Src(")
    assert seen[1] == "SELECT fn_Src('a') AS result"


def test_client_retries_proxy_errors_and_runs_layers_in_parallel():
    js = _read("static/validate.js")
    assert "async function _valFetch(url, opts)" in js
    assert "await fetch('/api/v1/notebooks/validate/execute'" not in js
    assert "[502, 503, 504, 520, 524]" in js
    assert "const VAL_CONCURRENCY = 10" in js
    body = js[js.index("async function _valAutopilot"):js.index("async function _valFetch")]
    assert "jobs.push(valRunAi(idx))" in body and "jobs.push(valRunExec(idx))" in body
    assert "await Promise.all(jobs)" in body and "await Promise.all(again)" in body


def test_capacity_for_parallel_work():
    assert "--threads=16" in _read("../app.yml")
    assert "var AI_CONVERT_CONCURRENCY = 8;" in _read("static/supplementary.js")


def test_converter_keeps_select_star():
    src = _read("ai_converter.py")
    assert "NEVER replace it with a" in src and 'select("*")' in src
