"""Fixes found in a real 85-notebook validation export: source side crashed (missing
import), wide harness output cut to 2,000 chars, 'PASS' without a source comparison,
equality parameters never filled, functions never run, AI review / conversion cut
long objects, abbreviated conversions not flagged, Autopilot skipping Run & compare."""
import json
import os
from unittest import mock

import notebook_validator as nv

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _read(rel):
    with open(os.path.join(HERE, rel), encoding="utf-8") as f:
        return f.read()


# ── source side / compare ────────────────────────────────────────────────────
def test_validate_module_imports_sql_dialects():
    import routes.validate as rv
    assert hasattr(rv, "sql_dialects")


def test_profile_source_reaches_the_connection(monkeypatch):
    """Regression: NameError 'sql_dialects' before any source query ran."""
    import routes.validate as rv
    monkeypatch.setattr(rv, "get_config", lambda: {"source": {"source_type": "azuresql", "server": "s"}})
    monkeypatch.setattr("source_registry.connector_type", lambda src: "azuresql")
    called = {}

    def boom(src, stype):
        called["yes"] = stype
        raise RuntimeError("no network in tests")
    monkeypatch.setattr(rv, "_sqlserver_conn", boom)
    static = {"dialect": "tsql", "params": []}
    try:
        rv._profile_source("banking.vw_X", "view", static, {})
    except RuntimeError as e:
        assert "no network" in str(e)
    assert called.get("yes") == "azuresql"


def test_no_source_result_is_never_pass():
    tgt = {"executed": True, "row_count": 3, "columns": ["a"], "sums": {}}
    res = nv.compare_profiles(None, tgt)
    assert res["status"] == nv.WARN
    assert "NOT COMPARED" in res["checks"][-1]["detail"]


def test_wide_harness_output_is_not_cut():
    import databricks_connector as dc
    big = json.dumps({"executed": True, "error": None, "row_count": 100,
                      "columns": [f"Column{i}" for i in range(80)],
                      "dtypes": {f"Column{i}": "decimal(18,2)" for i in range(80)},
                      "sums": {f"Column{i}": 12345.678 for i in range(80)}})
    assert len(big) > 2000
    c = dc.DatabricksConnector.__new__(dc.DatabricksConnector)
    c._sess = object()
    runs = {"tasks": [{"run_id": 7, "task_key": "t", "state": {}}], "state": {"life_cycle_state": "TERMINATED"}}
    c._api = lambda m, path: runs if "runs/get?" in path else {"notebook_output": {"result": big}}
    short = c.get_run_output(1)
    full = c.get_run_output(1, result_limit=1_000_000)
    assert short["notebook_truncated"] is True and len(short["notebook_result"]) == 2000
    assert nv.parse_harness_output(full["notebook_result"])["executed"] is True


# ── parameters ───────────────────────────────────────────────────────────────
def test_equality_params_get_sampling_queries():
    src = ("CREATE PROCEDURE banking.usp_CardMonthlyTrend @Year int AS SELECT MONTH(AuthorizedAt) m, "
           "SUM(Amount) a FROM banking.CardAuthorization ca WHERE YEAR(ca.AuthorizedAt) = @Year "
           "GROUP BY MONTH(AuthorizedAt)")
    st = nv.static_validate("banking.usp_CardMonthlyTrend", "stored_procedure", src, "x = 1\n",
                            source_type="azuresql")
    probes = nv.eq_param_probes(st, src, ["Year"])
    sql, label = probes["Year"][0]
    assert sql.startswith("SELECT TOP 1 YEAR([AuthorizedAt]) AS v FROM [banking].[CardAuthorization]")
    assert "ORDER BY COUNT(*) DESC" in sql and "year" in label


def test_sampling_rejects_odd_identifiers():
    st = {"source_tables": ["banking.Account; DROP TABLE x"], "params": []}
    assert nv.eq_param_probes(st, "SELECT * FROM t WHERE Id = @Id", ["Id"]) == {}


def test_execute_route_fills_equality_params(monkeypatch):
    import routes.validate as rv
    monkeypatch.setattr(rv, "_sample_eq_params", lambda st, sql, need: {n: {"value": "42", "reason": "sampled"} for n in need})
    monkeypatch.setattr(rv, "_profile_source", lambda *a: (None, "no source in tests"))

    class Conn:
        def upload_notebook(self, *a, **k):
            return {"success": True}

        def run_notebook(self, path, params):
            Conn.params = params
            return {"success": True, "run_id": 1, "run_url": "u"}
    monkeypatch.setattr(rv, "_connector", lambda d: Conn())
    from app import app
    src = "CREATE PROCEDURE banking.usp_GetBranchById @Id int AS SELECT * FROM banking.Branch WHERE BranchId = @Id"
    code = ('from pyspark.sql import functions as F\n'
            'catalog = dbutils.widgets.get("catalog")\nschema = dbutils.widgets.get("schema")\n'
            'Id = int(dbutils.widgets.get("Id"))\nbranch = spark.table(f"{catalog}.{schema}.Branch")\n'
            'result_df = branch.filter(F.col("BranchId") == Id)\ndisplay(result_df)\n')
    with mock.patch("routes.auth.get_current_user", return_value={"email": "a@t.com", "role": "Admin", "display_name": "A"}), \
         mock.patch("routes.validate.log_action"):
        r = app.test_client().post("/api/v1/notebooks/validate/execute", json={
            "name": "banking.usp_GetBranchById", "object_type": "stored_procedure", "code": code,
            "source_sql": src, "catalog": "silver", "schema": "hr"})
    d = r.get_json()
    assert d["success"] and not d.get("skipped"), d
    assert d["auto_params"]["Id"]["value"] == "42"
    assert Conn.params["Id"] == "42"


# ── functions ────────────────────────────────────────────────────────────────
def test_tsql_functions_now_run_on_the_source():
    st = {"params": [{"name": "BirthDate", "default": None}, {"name": "AsOf", "default": "GETDATE()"}],
          "returns_table": False}
    sql, args = nv.source_exec_statement("banking.fn_AgeInYears", "udf", st, {"BirthDate": "1990-05-01"})
    assert sql == "SELECT [banking].[fn_AgeInYears](?, DEFAULT) AS result" and args == ["1990-05-01"]
    st["returns_table"] = True
    sql, _ = nv.source_exec_statement("banking.fn_X", "udf", st, {"BirthDate": "1"})
    assert sql.startswith("SELECT * FROM [banking].[fn_X](")


def test_harness_calls_a_function_only_notebook():
    exits = []

    class _Nb:
        def exit(self, value=None):
            exits.append(value)
            raise SystemExit

    dbutils = mock.MagicMock()
    dbutils.notebook = _Nb()
    dbutils.widgets.get = lambda n: {"Value": "7"}[n]
    seen = {}

    class FakeDF:
        columns = ["result"]
        dtypes = [("result", "string")]

        def agg(self, *a, **k):
            seen["agg"] = True
            raise RuntimeError("agg reached")
    spark = mock.MagicMock()
    spark.createDataFrame = lambda rows, schema: (seen.setdefault("rows", rows), FakeDF())[1]
    code = "def double_it(v):\n    return int(v) * 2\n"
    h = nv.build_harness("banking.fn_DoubleIt", code, fn_params=["Value"])
    F = mock.MagicMock()
    F.lit = lambda v: (_ for _ in ()).throw(TypeError("no spark"))  # force the plain-value call
    import sys
    fake = mock.MagicMock()
    fake.functions = F
    with mock.patch.dict(sys.modules, {"pyspark": mock.MagicMock(), "pyspark.sql": fake}):
        fake.DataFrame = type("DataFrame", (), {})
        try:
            exec(compile(h, "harness", "exec"), {"spark": spark, "dbutils": dbutils})
        except SystemExit:
            pass
    assert seen.get("rows") == [("14",)]          # called with the widget value, result captured
    out = json.loads(exits[0])
    assert "no DataFrame" not in (out.get("error") or "")


# ── conversion completeness ──────────────────────────────────────────────────
def test_abbreviated_conversion_fails():
    src = "CREATE VIEW banking.vw_A AS SELECT a, b FROM banking.T"
    code = ('t = spark.table(f"{catalog}.{schema}.T")\n# ... remaining columns follow the same pattern\n'
            'result_df = t.select("a")\ndisplay(result_df)\n')
    st = nv.static_validate("banking.vw_A", "view", src, code, source_type="azuresql")
    c = [x for x in st["checks"] if x["id"] == "complete"]
    assert c and c[0]["status"] == nv.FAIL


def test_system_views_are_flagged():
    src = "CREATE VIEW gen.vw_TableSizes AS SELECT t.name FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id"
    st = nv.static_validate("gen.vw_TableSizes", "view", src, "x = 1\n", source_type="azuresql")
    assert any(x["id"] == "sysobj" for x in st["checks"])


def test_ai_review_sees_long_objects():
    long_sql = "CREATE PROCEDURE p AS SELECT " + ", ".join(f"c{i}" for i in range(4000)) + " FROM t"
    msgs = nv.ai_review_messages("p", long_sql, "x = 1\n", {"checks": []})
    assert "c3999" in msgs[-1]["content"]


def test_converter_continues_a_cut_off_reply(monkeypatch):
    import ai_converter as ac
    replies = [("```python\nx = 1\ny = ", {"choices": [{"finish_reason": "length"}], "usage": {"total_tokens": 5}}),
               ("2\n```", {"choices": [{"finish_reason": "stop"}], "usage": {"total_tokens": 3}})]
    monkeypatch.setattr(ac, "_invoke_chat", lambda payload, model: replies.pop(0))
    text, resp = ac._chat([{"role": "user", "content": "go"}], "m")
    assert ac._extract_code(text) == "x = 1\ny = 2"
    assert resp["_continued"] == 1 and resp["_truncated"] is False and resp["usage"]["total_tokens"] == 8


def test_converter_falls_back_when_budget_too_large(monkeypatch):
    import ai_converter as ac
    seen = []

    def inv(payload, model):
        seen.append(payload["max_tokens"])
        if payload["max_tokens"] > 16000:
            raise RuntimeError("max_tokens exceeds the maximum for this model")
        return "```python\nx = 1\n```", {"choices": [{"finish_reason": "stop"}]}
    monkeypatch.setattr(ac, "_invoke_chat", inv)
    ac._chat([{"role": "user", "content": "go"}], "m")
    assert seen == [32000, 16000]


def test_converter_sends_the_whole_source():
    src = _read("ai_converter.py")
    assert "sql_code[:12000]" not in src and "SOURCE_MAX = 150_000" in src
    assert "COMPLETENESS" in src and "Never abbreviate" in src


# ── client / export ──────────────────────────────────────────────────────────
def test_autopilot_always_runs_compare_and_review():
    js = _read("static/validate.js")
    assert "if(opts.auto){ opts.exec = true; opts.ai = true; }" in js
    assert "realDiff" in js and "Autopilot ${done}/${total} done" in js


def test_export_explains_missing_layers():
    import validation_export as ve
    assert ve.layer_status({"read_only": False}, "exec") == "n/a (writes data)"
    assert ve.layer_status({"read_only": True, "autopilot": {"queued": True}}, "exec") == "queued"
    assert ve.layer_status({"read_only": True, "exec": {"state": "x"}}, "exec") == "running"
    assert ve.layer_status({"read_only": True}, "ai") == "not run"
    assert ve.source_compared({"checks": [{"id": "exec_run"}, {"id": "exec_count"}]}) == "Yes"
    assert ve.source_compared({"checks": [{"id": "exec_run"}, {"id": "exec_cmp"}]}).startswith("No")


def test_pymssql_gets_percent_placeholders():
    import routes.validate as rv
    Pym = type("Connection", (), {"__module__": "pymssql._pymssql"})
    Odbc = type("Connection", (), {"__module__": "pyodbc"})
    stmt = "EXEC [banking].[usp_X] @Id = ?, @Name = ?"
    assert rv._bind_style(Pym(), stmt) == "EXEC [banking].[usp_X] @Id = %s, @Name = %s"
    assert rv._bind_style(Odbc(), stmt) == stmt
    assert rv._bind_style(Pym(), "SELECT '5%' AS p, ?") == "SELECT '5%%' AS p, %s"
