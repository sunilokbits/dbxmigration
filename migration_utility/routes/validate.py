"""Validate blueprint — pre-deploy checks for converted notebooks (Deploy page).

Endpoints (all JSON, all login-protected):
  POST /api/v1/notebooks/validate               static + Unity Catalog checks (fast)
  POST /api/v1/notebooks/validate/execute       run source (rolled back) + submit serverless harness run
  POST /api/v1/notebooks/validate/execute/status  poll the harness run, compare with source
  POST /api/v1/notebooks/validate/ai-review     LLM review of logic differences
  POST /api/v1/notebooks/validate/export        results the page holds -> .xlsx download

The app runs gunicorn with several workers, so nothing is cached server-side
between calls: the client sends the source profile back when it polls.
"""
import re
import time

from flask import Blueprint, Response, request, jsonify

from .auth import login_required
from log_config import get_logger
from audit import log_action
from config_cache import get_config, get_databricks_token, normalize_host
from keyvault_helper import is_masked
from security import stored_databricks_token_for
import notebook_validator as nv
import sql_dialects

logger = get_logger(__name__)
validate_bp = Blueprint("validate", __name__, url_prefix="/api/v1")

_SOURCE_ROW_CAP = 100_000
_SQLSERVER_FAMILY = ("sqlserver", "azuresql", "synapse")
_VALIDATE_WORKERS = 8
# The harness exits with JSON stats (columns, dtypes, SUMs); wide results are
# far over the 2,000 characters other callers keep, and a cut JSON can't parse.
_HARNESS_RESULT_CAP = 1_000_000
_SOURCE_QUERY_TIMEOUT = 150


def _source_sql_for(name: str, given: str) -> str:
    if (given or "").strip():
        return given
    try:
        from stored_procedures import ALL_OBJECTS
        return (ALL_OBJECTS.get(name) or {}).get("code", "") or ""
    except Exception:
        return ""


def _connector(data: dict):
    from databricks_connector import DatabricksConnector
    cfg = get_config()
    host = normalize_host(data.get("host") or cfg.get("databricks_host", ""))
    token = (data.get("token") or "").strip()
    if not token or is_masked(token):
        token = stored_databricks_token_for(host)
    if not host:
        raise RuntimeError("Databricks host is not configured (Settings → deployconfig.json).")
    return DatabricksConnector(host, token)


def _source_type() -> str:
    """Connector type of the configured source (snowflake, sqlserver, …) — tells
    the validator which SQL dialect the source objects are written in."""
    try:
        cfg = get_config() or {}
        src = cfg.get("source") if isinstance(cfg.get("source"), dict) else {}
        if not src:
            return ""
        from source_registry import connector_type
        return connector_type(src)
    except Exception:
        return ""


def _stype_for(name: str, sql: str, configured: str) -> str:
    """Source type for one object: the built-in demo objects are T-SQL whatever
    source is configured; everything else was loaded from the configured source."""
    try:
        from stored_procedures import ALL_OBJECTS
        o = ALL_OBJECTS.get(name)
        if o and (not (sql or "").strip() or (o.get("code") or "").strip() == (sql or "").strip()):
            return "sqlserver"
    except Exception:
        pass
    return configured


def _catalog_query(sql: str):
    import dbsql_client
    return dbsql_client.execute_query(sql)


@validate_bp.route("/notebooks/validate", methods=["POST"])
@login_required
def validate_notebooks():
    data = request.get_json(force=True) or {}
    objects = data.get("objects") or []
    if not objects:
        return jsonify({"success": False, "error": "No converted notebooks to validate — run Convert to PySpark first."}), 400
    helper = data.get("helper_code", "") or ""
    catalog = (data.get("catalog") or "").strip()
    schema = (data.get("schema") or "").strip()
    bad = nv.target_name_error(catalog, schema)
    if bad:
        return jsonify({"success": False, "error": bad}), 400
    check_catalog = bool(data.get("check_catalog")) and catalog and schema

    stype = (data.get("source_type") or "").strip().lower() or _source_type()

    def one(o):
        name = (o.get("name") or "").strip()
        try:
            src_sql = _source_sql_for(name, o.get("source_sql"))
            r = nv.static_validate(name, o.get("object_type", ""), src_sql,
                                   o.get("code", ""), helper, source_type=_stype_for(name, src_sql, stype))
            if check_catalog and r["checks"][0]["status"] == nv.PASS:
                r["checks"].append(nv.catalog_validate(r, catalog, schema, _catalog_query))
                r["status"] = nv.overall(r["checks"])
            return r
        except Exception as e:  # never let one object break the batch
            logger.exception("Validation crashed for %s", name)
            return {"name": name, "object_type": o.get("object_type", ""), "status": nv.FAIL, "read_only": False,
                    "checks": [nv._chk("internal", "Validator", nv.FAIL, f"Validator error: {str(e)[:300]}")]}

    # Objects are independent: check them in parallel (the Unity Catalog lookups
    # are network-bound), results in the order they were sent.
    if len(objects) > 1:
        import threading
        import dbsql_client
        results = [None] * len(objects)
        nxt = iter(range(len(objects)))
        lock = threading.Lock()

        def worker():
            # each worker reuses one warehouse connection, closed when it is done
            try:
                while True:
                    with lock:
                        i = next(nxt, None)
                    if i is None:
                        return
                    results[i] = one(objects[i])
            finally:
                if check_catalog:
                    dbsql_client.close_thread_connection()

        threads = [threading.Thread(target=worker, daemon=True)
                   for _ in range(min(_VALIDATE_WORKERS, len(objects)))]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
    else:
        results = [one(o) for o in objects]

    summary = {s: sum(1 for r in results if r["status"] == s) for s in (nv.PASS, nv.WARN, nv.FAIL)}
    try:
        log_action("notebooks_validated", "notebook", ",".join(r["name"] for r in results)[:200],
                   {"summary": summary, "catalog": catalog, "schema": schema})
    except Exception:
        pass
    return jsonify({"success": True, "results": results, "summary": summary,
                    "validated_at": time.strftime("%Y-%m-%d %H:%M:%S")})


# ── Execution check ─────────────────────────────────────────────────────────

def _profile_source(name: str, object_type: str, static: dict, params: dict):
    """(profile, message). Runs the source object inside a transaction that is
    always rolled back; only called for objects proven read-only."""
    cfg = get_config() or {}
    src = cfg.get("source") if isinstance(cfg.get("source"), dict) else {}
    from source_registry import connector_type
    stype = connector_type(src) if src else ""
    dialect = static.get("dialect") or "tsql"
    src_dialect = sql_dialects.from_source_type(stype)
    if src_dialect and src_dialect != dialect:
        return None, (f"The object is {nv.DIALECT_LABEL.get(dialect, dialect)} but the configured source is "
                      f"{src.get('source_type') or 'none'}; only the Databricks side was run.")
    if stype == "snowflake":
        return _profile_snowflake_source(src, name, object_type, static, params)
    if stype == "redshift":
        return _profile_redshift_source(src, name, object_type, static, params)
    if stype in ("oracle", "teradata"):
        return _profile_rdbms_source(src, stype, name, object_type, static, params)
    if stype not in _SQLSERVER_FAMILY:
        return None, (f"Source comparison needs a SQL Server / Azure SQL / Synapse, Snowflake, Redshift, "
                      f"Oracle or Teradata source "
                      f"in Settings (current: {src.get('source_type') or 'none'}); only the Databricks side was run.")
    stmt, args = nv.source_exec_statement(name, object_type, static, params)
    if stmt is None:
        return None, args
    conn = _sqlserver_conn(src, stype)
    try:
        try:
            conn.autocommit = False          # pyodbc
        except Exception:
            try:
                conn.autocommit(False)       # pymssql
            except Exception:
                pass
        cur = conn.cursor()
        cur.execute("SET NOCOUNT ON")
        # Views / table functions: COUNT and SUMs computed by the source itself — exact for any
        # size, no 100,000-row cap, and seconds instead of streaming every row to the app.
        if stmt.startswith("SELECT * FROM "):
            try:
                prof = _aggregate_profile(conn, cur, stmt, args)
                if prof:
                    return prof, ""
            except Exception as e:
                logger.info("Source aggregate profile fell back to row fetch for %s: %s", name, str(e)[:200])
                try:
                    conn.rollback()
                except Exception:
                    pass
        if args:
            cur.execute(_bind_style(conn, stmt), tuple(args))
        else:
            cur.execute(stmt)
        # A proc may emit several result sets; compare the last one with rows.
        cols, rows, capped = [], [], False
        while True:
            if cur.description:
                c = [d[0] for d in cur.description]
                r = cur.fetchmany(_SOURCE_ROW_CAP + 1)
                cols, rows = c, r
                capped = len(r) > _SOURCE_ROW_CAP
                rows = rows[:_SOURCE_ROW_CAP]
            try:
                if not cur.nextset():
                    break
            except Exception:
                break
        if not cols:
            return None, "Source object returned no result set."
        scalar = (object_type or "").lower() == "udf" and not static.get("returns_table")
        return nv.profile_rows(cols, rows, capped, scalar=scalar), ""
    finally:
        try:
            conn.rollback()
        except Exception:
            pass
        try:
            conn.close()
        except Exception:
            pass


def _profile_snowflake_source(src: dict, name: str, object_type: str, static: dict, params: dict):
    """Snowflake side of Run & compare. Only read-only objects get here (the
    caller checks static['read_only']); the session also runs in a transaction
    that is rolled back, and the statement is a SELECT / CALL of that object."""
    database = (src.get("database") or "").strip()
    stmt, args = nv.source_exec_statement(name, object_type, static, params, dialect="snowflake",
                                          database=database, schema=(src.get("schema") or "").strip())
    if stmt is None:
        return None, args
    from config_cache import get_source_password
    import snowflake_connector
    password = get_source_password(source_type=src.get("source_type", ""))
    conn = snowflake_connector.get_snowflake_connection(
        account=(src.get("account") or src.get("server") or "").strip(),
        username=(src.get("username") or "").strip(), password=password, database=database,
        warehouse=(src.get("warehouse") or "").strip(), role=(src.get("role") or "").strip(), timeout=30)
    try:
        cur = conn.cursor()
        cur.execute("BEGIN")
        cur.execute(stmt, tuple(args)) if args else cur.execute(stmt)
        if not cur.description:
            return None, "Source object returned no result set."
        cols = [d[0] for d in cur.description]
        rows = cur.fetchmany(_SOURCE_ROW_CAP + 1)
        capped = len(rows) > _SOURCE_ROW_CAP
        otype = (object_type or "").lower()
        # a scalar UDF / a procedure that RETURNs one value -> compare the value
        scalar = (otype == "udf" and not static.get("returns_table")) or \
            (otype in ("stored_procedure", "procedure") and len(cols) == 1 and len(rows) == 1
             and not static.get("returns_table"))
        return nv.profile_rows(cols, rows[:_SOURCE_ROW_CAP], capped, scalar=scalar), ""
    finally:
        try:
            conn.cursor().execute("ROLLBACK")
        except Exception:
            pass
        try:
            conn.close()
        except Exception:
            pass


def _profile_redshift_source(src: dict, name: str, object_type: str, static: dict, params: dict):
    """Redshift side of Run & compare: read-only objects only (the caller checks
    static['read_only']); runs in a transaction that is always rolled back, with a
    statement timeout."""
    stmt, args = nv.source_exec_statement(name, object_type, static, params, dialect="redshift",
                                          schema=(src.get("schema") or "").strip())
    if stmt is None:
        return None, args
    from config_cache import get_source_password
    from redshift_client import get_redshift_connection
    password = get_source_password(source_type=src.get("source_type", ""))
    conn = get_redshift_connection(server=(src.get("server") or "").strip(),
                                   username=(src.get("username") or "").strip(), password=password,
                                   database=(src.get("database") or "").strip(), timeout=30)
    try:
        try:
            conn.autocommit = False
        except Exception:
            pass
        cur = conn.cursor()
        cur.execute("SET statement_timeout TO 120000")
        cur.execute(stmt, tuple(args)) if args else cur.execute(stmt)
        if not cur.description:
            return None, "Source object returned no result set."
        cols = [d[0] for d in cur.description]
        rows = cur.fetchmany(_SOURCE_ROW_CAP + 1)
        capped = len(rows) > _SOURCE_ROW_CAP
        otype = (object_type or "").lower()
        scalar = (otype == "udf" and not static.get("returns_table")) or \
            (otype in ("stored_procedure", "procedure") and len(cols) == 1 and len(rows) == 1)
        return nv.profile_rows(cols, [tuple(r) for r in rows[:_SOURCE_ROW_CAP]], capped, scalar=scalar), ""
    finally:
        try:
            conn.rollback()
        except Exception:
            pass
        try:
            conn.close()
        except Exception:
            pass


def _rdbms_schema(src: dict, stype: str) -> str:
    """Schema for unqualified object names: the saved schema, else Teradata's default
    database / the Oracle login's own schema."""
    sch = (src.get("schema") or "").strip()
    if sch:
        return sch
    if stype == "teradata":
        return (src.get("database") or "").strip()
    return (src.get("username") or "").strip().upper()


def _profile_rdbms_source(src: dict, stype: str, name: str, object_type: str, static: dict, params: dict):
    """Oracle / Teradata side of Run & compare. Only read-only objects get here (the caller
    checks static['read_only']); autocommit is off and the work is always rolled back, with a
    statement timeout. Views and table functions are read with the database's own row limit
    (FETCH FIRST / TOP); when that cap is hit, COUNT and SUMs are computed by the source."""
    import rdbms_client
    stmt, args = nv.source_exec_statement(name, object_type, static, params, dialect=stype,
                                          schema=_rdbms_schema(src, stype))
    if stmt is None:
        return None, args
    from config_cache import get_source_password
    password = get_source_password(source_type=src.get("source_type", ""))
    conn = rdbms_client.connect_cfg(dict(src, source_type=stype), password, timeout=20,
                                    query_timeout=_SOURCE_QUERY_TIMEOUT)
    otype = (object_type or "").lower()
    try:
        cur = conn.cursor()
        if stype == "teradata":
            cur.execute("{fn teradata_nativesql}{fn teradata_autocommit_off}")
        is_select = stmt.lstrip().upper().startswith("SELECT")
        run_sql = rdbms_client.limit_rows(stype, stmt, _SOURCE_ROW_CAP + 1) if is_select and \
            (otype == "view" or static.get("returns_table")) else stmt
        out_vars, bind = [], []
        for a in args:
            if stype == "oracle" and a in (nv.OUT_CURSOR, nv.OUT_SCALAR):
                import oracledb
                v = cur.var(oracledb.DB_TYPE_CURSOR if a == nv.OUT_CURSOR else str)
                out_vars.append((a, v))
                bind.append(v)
            else:
                bind.append(a)
        sql = rdbms_client.bind_style(stype, run_sql)
        cur.execute(sql, bind) if bind else cur.execute(sql)

        cols, rows = [], []
        if stype == "oracle":
            ref = [v for k, v in out_vars if k == nv.OUT_CURSOR]
            src_cur = None
            if cur.description:
                src_cur = cur
            elif ref:
                src_cur = ref[0].getvalue()
            else:
                try:
                    implicit = cur.getimplicitresults()
                except Exception:
                    implicit = []
                src_cur = implicit[-1] if implicit else None
            if src_cur is not None and getattr(src_cur, "description", None):
                cols = [d[0] for d in src_cur.description]
                rows = src_cur.fetchmany(_SOURCE_ROW_CAP + 1)
            else:
                scal = [v for k, v in out_vars if k == nv.OUT_SCALAR]
                if len(scal) == 1:
                    return nv.profile_rows(["result"], [(scal[0].getvalue(),)], False, scalar=True), ""
        else:
            # CALL returns OUT parameters first, then dynamic result sets: compare the last one.
            while True:
                if cur.description:
                    cols = [d[0] for d in cur.description]
                    rows = cur.fetchmany(_SOURCE_ROW_CAP + 1)
                try:
                    if not cur.nextset():
                        break
                except Exception:
                    break
        if not cols:
            return None, "Source object returned no result set."
        rows = [tuple(r) for r in rows]
        capped = len(rows) > _SOURCE_ROW_CAP
        rows = rows[:_SOURCE_ROW_CAP]
        scalar = (otype == "udf" and not static.get("returns_table")) or \
            (otype in ("stored_procedure", "procedure") and len(cols) == 1 and len(rows) == 1
             and not static.get("returns_table"))
        if capped and is_select:
            try:
                exact = _rdbms_aggregate_profile(cur, stype, stmt, [b for b in bind], cols, rows)
                if exact:
                    return exact, ""
            except Exception as e:
                logger.info("Source aggregate profile failed for %s: %s", name, str(e)[:200])
        return nv.profile_rows(cols, rows, capped, scalar=scalar), ""
    finally:
        try:
            conn.rollback()
        except Exception:
            pass
        try:
            conn.close()
        except Exception:
            pass


def _rdbms_aggregate_profile(cur, stype: str, stmt: str, args: list, cols: list, rows: list):
    """Exact COUNT(*) and SUMs of the numeric columns (as seen in the fetched rows) of a
    SELECT, computed on the source. Oracle takes no AS before a subquery alias."""
    import rdbms_client
    nums = [c for i, c in enumerate(cols)
            if any(isinstance(r[i], (int, float)) or type(r[i]).__name__ == "Decimal" for r in rows)
            and not any(isinstance(r[i], bool) for r in rows)]
    q = rdbms_client.quote_ident
    agg = "SELECT COUNT(*)" + "".join(f", SUM(CAST(x.{q(c)} AS FLOAT))" for c in nums) + \
          f" FROM ({stmt}) {'x' if stype == 'oracle' else 'AS x'}"
    sql = rdbms_client.bind_style(stype, agg)
    cur.execute(sql, args) if args else cur.execute(sql)
    row = cur.fetchone()
    sums = {c: (0.0 if row[i + 1] is None else float(row[i + 1])) for i, c in enumerate(nums)}
    return {"row_count": int(row[0]), "columns": list(cols), "sums": sums, "capped": False, "exact": True}


_NUMERIC_SQL = re.compile(r"^(tinyint|smallint|int|bigint|decimal|numeric|money|smallmoney|float|real)\b", re.I)


def _aggregate_profile(conn, cur, stmt: str, args: list):
    """Profile a SELECT * FROM <view | table function> without fetching its rows: column
    names/types from sys.dm_exec_describe_first_result_set, then one
    SELECT COUNT_BIG(*), SUM(CAST(col AS FLOAT)) ... FROM (<stmt>) x. Same numeric
    rule as the harness (bit is boolean, not summed). None when it can't describe."""
    desc_sql = stmt.replace("?", "NULL")
    cur.execute("SELECT name, system_type_name FROM sys.dm_exec_describe_first_result_set(%s, NULL, 0) "
                "WHERE is_hidden = 0 ORDER BY column_ordinal" if _is_pymssql(conn) else
                "SELECT name, system_type_name FROM sys.dm_exec_describe_first_result_set(?, NULL, 0) "
                "WHERE is_hidden = 0 ORDER BY column_ordinal", (desc_sql,))
    meta = [(r[0], str(r[1] or "")) for r in cur.fetchall() if r[0]]
    if not meta:
        return None
    nums = [c for c, t in meta if _NUMERIC_SQL.match(t)]
    q = lambda c: "[" + c.replace("]", "]]") + "]"
    agg = "SELECT COUNT_BIG(*) AS __n" + "".join(f", SUM(CAST(x.{q(c)} AS FLOAT)) AS s{i}" for i, c in enumerate(nums)) \
          + f" FROM ({stmt}) AS x"
    if args:
        cur.execute(_bind_style(conn, agg), tuple(args))
    else:
        cur.execute(agg)
    row = cur.fetchone()
    sums = {c: (0.0 if row[i + 1] is None else float(row[i + 1])) for i, c in enumerate(nums)}
    return {"row_count": int(row[0]), "columns": [c for c, _ in meta], "sums": sums, "capped": False,
            "exact": True}


def _is_pymssql(conn) -> bool:
    mod = (type(conn).__module__ or "") + " " + type(conn).__name__
    return "pymssql" in mod.lower() or "_mssql" in mod.lower()


def _bind_style(conn, stmt: str) -> str:
    """The statements use '?' placeholders (pyodbc). pymssql wants '%s' (and a literal
    '%' doubled) — sending '?' to it failed every parameterised source call with
    "Incorrect syntax near '?'"."""
    if _is_pymssql(conn):
        return stmt.replace("%", "%%").replace("?", "%s")
    return stmt


def _sqlserver_conn(src: dict, stype: str):
    server = (src.get("server") or "").strip()
    database = (src.get("database") or "").strip()
    username = (src.get("username") or "").strip()
    if stype in ("azuresql", "synapse") and server and "." not in server:
        server += ".database.windows.net"
    from config_cache import get_source_password
    password = get_source_password(source_type=src.get("source_type", ""))
    from sql_pool import get_connection
    # 20 s to connect, but statements may run longer: search procs scanning big tables
    # timed out at 20 s ("TDS server connection timed out").
    return get_connection(stype, server, database, username, password, timeout=20,
                          query_timeout=_SOURCE_QUERY_TIMEOUT)


def _sample_eq_params(static: dict, src_sql: str, names: list[str]) -> dict:
    """{param: {"value", "reason"}} for equality parameters, sampled read-only from the
    configured SQL Server-family source (most frequent non-NULL value of the column the
    parameter is compared with). Anything that fails is simply left for the user."""
    dialect = static.get("dialect") or "tsql"
    if not names or dialect not in ("tsql", "oracle", "teradata"):
        return {}
    try:
        cfg = get_config() or {}
        src = cfg.get("source") if isinstance(cfg.get("source"), dict) else {}
        from source_registry import connector_type
        stype = connector_type(src) if src else ""
        if stype in ("oracle", "teradata"):
            return _sample_eq_params_rdbms(src, stype, static, src_sql, names) if dialect == stype else {}
        if stype not in _SQLSERVER_FAMILY or dialect != "tsql":
            return {}
        probes = nv.eq_param_probes(static, src_sql, names)
        years = [n for n in names if n not in probes and re.search(r"year", n, re.I)]
        if not probes and not years:
            return {}
        conn = _sqlserver_conn(src, stype)
    except Exception as e:
        logger.info("Parameter sampling skipped: %s", str(e)[:200])
        return {}
    out = {}
    try:
        cur = conn.cursor()
        for name, cands in probes.items():
            for sql, label in cands[:4]:
                try:
                    cur.execute(sql)
                    row = cur.fetchone()
                except Exception:
                    continue            # column not in this table -> next candidate
                if row and row[0] is not None:
                    v = row[0]
                    v = v.isoformat() if hasattr(v, "isoformat") else str(v)
                    out[name] = {"value": v, "reason": f"real value sampled from {label} (most frequent)"}
                    break
        # @Year used in a range (DATEFROMPARTS(@Year, 1, 1) <= d …): the busiest year of a date
        # column of the source tables, preferring columns the procedure mentions.
        for name in years:
            for t in static.get("source_tables", [])[:4]:
                parts = [x.strip("[]") for x in t.split(".") if x.strip("[]")]
                if not parts or not all(re.match(r"^\w+$", x) for x in parts):
                    continue
                sch, tbl = (parts[-2] if len(parts) > 1 else "dbo"), parts[-1]
                try:
                    cur.execute(_bind_style(conn, "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE "
                                                  "TABLE_SCHEMA = ? AND TABLE_NAME = ? AND DATA_TYPE IN "
                                                  "('date','datetime','datetime2','smalldatetime','datetimeoffset')"),
                                (sch, tbl))
                    cols = [r[0] for r in cur.fetchall() if re.match(r"^\w+$", r[0] or "")]
                except Exception:
                    continue
                cols.sort(key=lambda c: 0 if re.search(r"\b" + re.escape(c) + r"\b", src_sql or "", re.I) else 1)
                for c in cols[:2]:
                    try:
                        cur.execute(f"SELECT TOP 1 YEAR([{c}]) FROM [{sch}].[{tbl}] WHERE [{c}] IS NOT NULL "
                                    f"GROUP BY YEAR([{c}]) ORDER BY COUNT(*) DESC")
                        row = cur.fetchone()
                    except Exception:
                        continue
                    if row and row[0] is not None:
                        out[name] = {"value": str(row[0]), "reason": f"busiest year in {sch}.{tbl}.{c}"}
                        break
                if name in out:
                    break
    finally:
        try:
            conn.close()
        except Exception:
            pass
    return out


def _sample_eq_params_rdbms(src: dict, stype: str, static: dict, src_sql: str, names: list[str]) -> dict:
    """Oracle / Teradata version of _sample_eq_params: most frequent value of the compared
    column, read-only (FETCH FIRST 1 ROWS ONLY / TOP 1). Failures are left for the user."""
    probes = nv.eq_param_probes(static, src_sql, names, dialect=stype)
    if not probes:
        return {}
    try:
        import rdbms_client
        from config_cache import get_source_password
        conn = rdbms_client.connect_cfg(dict(src, source_type=stype),
                                        get_source_password(source_type=src.get("source_type", "")),
                                        timeout=20, query_timeout=_SOURCE_QUERY_TIMEOUT)
    except Exception as e:
        logger.info("Parameter sampling skipped: %s", str(e)[:200])
        return {}
    out = {}
    try:
        cur = conn.cursor()
        for name, cands in probes.items():
            for sql, label in cands[:4]:
                try:
                    cur.execute(sql)
                    row = cur.fetchone()
                except Exception:
                    continue
                if row and row[0] is not None:
                    v = row[0]
                    v = v.isoformat() if hasattr(v, "isoformat") else str(v)
                    out[name] = {"value": v, "reason": f"real value sampled from {label} (most frequent)"}
                    break
    finally:
        try:
            conn.rollback()
        except Exception:
            pass
        try:
            conn.close()
        except Exception:
            pass
    return out


def _harness_dir(workspace_path: str) -> str:
    base = (workspace_path or "/Shared/Migrations").rstrip("/")
    return f"{base}/_validation"


@validate_bp.route("/notebooks/validate/execute", methods=["POST"])
@login_required
def validate_execute():
    d = request.get_json(force=True) or {}
    name = (d.get("name") or "").strip()
    otype = d.get("object_type", "")
    code = d.get("code", "")
    helper = d.get("helper_code", "") or ""
    catalog = (d.get("catalog") or "").strip()
    schema = (d.get("schema") or "").strip()
    params = d.get("params") or {}
    if not name or not code:
        return jsonify({"success": False, "error": "name and code are required"}), 400
    bad = nv.target_name_error(catalog, schema)
    if bad:
        return jsonify({"success": False, "error": bad}), 400

    src_sql = _source_sql_for(name, d.get("source_sql"))
    stype = _stype_for(name, src_sql, (d.get("source_type") or "").strip().lower() or _source_type())
    static = nv.static_validate(name, otype, src_sql, code, helper, source_type=stype)
    if not static["read_only"]:
        return jsonify({"success": True, "skipped": True,
                        "reason": "Execution check only runs for read-only objects (no INSERT/UPDATE/MERGE/"
                                  "DELETE, nested EXEC or dynamic SQL on either side, no notebook writes)."})
    if static["status"] == nv.FAIL:
        return jsonify({"success": True, "skipped": True,
                        "reason": "Fix the failing static checks first — the notebook would fail at runtime."})
    # Autopilot: fill range / LIKE / TOP parameters that have no source default with values that
    # cover every row, so Run & compare needs no typing. Values the user typed always win.
    auto = nv.suggest_param_values(static, src_sql, params)
    params = {**{k: v["value"] for k, v in auto.items()}, **{k.lstrip("@"): v for k, v in params.items()
                                                             if str(v).strip() != ""}}
    need = nv.missing_param_values(static, params)
    if need:
        # Equality parameters (WHERE Id = @Id, YEAR(d) = @Year): sample a real value from the source.
        sampled = _sample_eq_params(static, src_sql, need)
        if sampled:
            auto.update(sampled)
            params = {**{k: v["value"] for k, v in sampled.items()}, **params}
            need = nv.missing_param_values(static, params)
    if need and (otype or "").lower() == "udf":
        # Functions: both sides get the same test input, so a typed sample value is a fair test.
        sampled = nv.sample_function_args(static, need)
        auto.update(sampled)
        params = {**{k: v["value"] for k, v in sampled.items()}, **params}
        need = nv.missing_param_values(static, params)
    if need:
        return jsonify({"success": True, "skipped": True, "needs_params": need,
                        "reason": "Enter values for parameters without a source default: "
                                  + ", ".join(("@" if static.get("dialect", "tsql") == "tsql" else "") + n for n in need)})

    try:
        src_profile, src_msg = _profile_source(name, otype, static, params)
    except Exception as e:
        logger.warning("Source profile failed for %s: %s", name, str(e)[:300])
        src_profile, src_msg = None, f"Source query failed: {str(e)[:300]}"

    try:
        conn = _connector(d)
        folder = _harness_dir(d.get("workspace_path"))
        nb_name = re.sub(r"[^\w\-]", "_", name)[:80] + "__validate_" + time.strftime("%Y%m%d%H%M%S")
        table_map = {}
        if len(nv.parse_targets(catalog, schema)) > 1:
            try:
                table_map = nv.harness_table_map(static, catalog, schema, _catalog_query)
            except Exception as e:  # run anyway against the first target
                logger.warning("Table lookup across targets failed for %s: %s", name, str(e)[:300])
        up = conn.upload_notebook(nb_name, nv.build_harness(name, code, helper, table_map,
                                                         fn_params=[p["name"] for p in static.get("params", []) if not p.get("output")]
                                                         if (otype or "").lower() == "udf" else None), path=folder)
        if not up.get("success"):
            return jsonify({"success": False, "error": "Could not upload validation harness: "
                            + str(up.get("error") or up.get("message"))[:300]})
        path = f"{folder}/{nb_name}"
        run = conn.run_notebook(path, nv.harness_params(static, catalog, schema, params))
        if not run.get("success"):
            conn.delete_notebook(path)
            return jsonify({"success": False, "error": "Serverless run could not start: " + str(run.get("message"))[:300]})
    except Exception as e:
        logger.exception("validate_execute failed for %s", name)
        return jsonify({"success": False, "error": str(e)[:300]}), 500

    log_action("notebook_validation_run", "notebook", name, {"run_id": run.get("run_id"), "harness": path})
    return jsonify({"success": True, "run_id": run.get("run_id"), "run_url": run.get("run_url"),
                    "harness_path": path, "source_profile": src_profile, "source_message": src_msg,
                    "auto_params": auto})


@validate_bp.route("/notebooks/validate/execute/status", methods=["POST"])
@login_required
def validate_execute_status():
    d = request.get_json(force=True) or {}
    run_id = d.get("run_id")
    path = d.get("harness_path") or ""
    if not run_id:
        return jsonify({"success": False, "error": "run_id is required"}), 400
    if path and "/_validation/" not in path:
        return jsonify({"success": False, "error": "harness_path must be inside a _validation folder"}), 400
    try:
        conn = _connector(d)
        st = conn.get_run_status(int(run_id))
        if not st.get("success"):
            return jsonify({"success": False, "error": st.get("message")})
        life = (st.get("life_cycle") or "").upper()
        if life not in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
            return jsonify({"success": True, "done": False, "state": life or "PENDING"})
        out = conn.get_run_output(int(run_id), result_limit=_HARNESS_RESULT_CAP)
        if path:  # remove the throwaway harness before anything below can fail
            try:
                conn.delete_notebook(path)
            except Exception:
                logger.warning("Could not delete validation harness %s", path, exc_info=True)
        tgt = nv.parse_harness_output(out.get("notebook_result"))
        if not out.get("notebook_result") and (out.get("error") or st.get("state_message")):
            tgt = {"executed": False, "error": (out.get("error") or st.get("state_message"))[:1500]}
        cmp_ = nv.compare_profiles(d.get("source_profile"), tgt)
        if tgt.get("redirected"):
            cmp_["checks"].append(nv._chk("exec_tables", "Table locations", nv.INFO,
                                          f"{len(tgt['redirected'])} table(s) read from the matching catalog/schema "
                                          "in the validation target list.", tgt["redirected"]))
        if d.get("source_message"):
            cmp_["checks"].append(nv._chk("exec_src", "Source side", nv.INFO, d["source_message"]))
        return jsonify({"success": True, "done": True, "status": cmp_["status"], "checks": cmp_["checks"],
                        "target_profile": {k: tgt.get(k) for k in ("row_count", "columns", "sums", "result_source")}})
    except Exception as e:
        logger.exception("validate status failed for run %s", run_id)
        return jsonify({"success": False, "error": str(e)[:300]}), 500


@validate_bp.route("/notebooks/validate/ai-review", methods=["POST"])
@login_required
def validate_ai_review():
    d = request.get_json(force=True) or {}
    name = (d.get("name") or "").strip()
    code = d.get("code", "")
    src = _source_sql_for(name, d.get("source_sql"))
    if not code or not src:
        return jsonify({"success": False, "error": "AI review needs both the source SQL and the converted notebook."}), 400
    model = (d.get("model") or "databricks-claude-sonnet-5").strip()
    try:
        from ai_converter import _invoke_chat
        stype = _stype_for(name, src, (d.get("source_type") or "").strip().lower() or _source_type())
        static = nv.static_validate(name, d.get("object_type", ""), src, code, d.get("helper_code", ""),
                                    source_type=stype)
        messages = nv.ai_review_messages(name, src, code, static)
        # Reasoning models can spend a small budget thinking and never write the
        # verdict: give room, and retry once with more when no verdict came back.
        review = {}
        for budget in (6000, 12000):
            text, _ = _invoke_chat({"messages": messages, "max_tokens": budget}, model, feature="validate_review")
            review = nv.parse_ai_review(text)
            if not review.get("no_verdict"):
                break
        return jsonify({"success": True, "model": model, **review})
    except Exception as e:
        logger.warning("AI review failed for %s: %s", name, str(e)[:300])
        from ai_converter import short_error
        return jsonify({"success": False, "error": short_error(e)})


@validate_bp.route("/notebooks/validate/ai-fix", methods=["POST"])
@login_required
def validate_ai_fix():
    """Fix with AI: the failed checks go back to the converter model, which
    regenerates the notebook; re-validated after each round (max 2)."""
    d = request.get_json(force=True) or {}
    name = (d.get("name") or "").strip()
    code = d.get("code", "") or ""
    otype = d.get("object_type", "") or ""
    src = _source_sql_for(name, d.get("source_sql"))
    if not name or not code or not src:
        return jsonify({"success": False, "error": "Fix with AI needs the source SQL and the converted notebook."}), 400
    problems = [str(p)[:400] for p in (d.get("problems") or []) if isinstance(p, (str, int, float))][:30]
    model = (d.get("model") or "databricks-claude-opus-4-7").strip()
    stype = _stype_for(name, src, (d.get("source_type") or "").strip().lower() or _source_type())
    # With a validation target, the Unity Catalog table check counts in "never worse" and the
    # model is told which tables really exist there (names + columns), so it cannot rename them.
    catalog = (d.get("catalog") or "").strip()
    schema = (d.get("schema") or "").strip()
    extra_check, uc_tables = None, None
    if catalog and schema and not nv.target_name_error(catalog, schema):
        def extra_check(res):
            return nv.catalog_validate(res, catalog, schema, _catalog_query)
        try:
            before = nv.static_validate(name, otype, src, code, source_type=stype)
            keys = [k for k in before.get("tables", []) if re.match(r"^\w+$", k)]
            if keys:
                found = nv.locate_tables(keys, nv.parse_targets(catalog, schema), _catalog_query)
                uc_tables = {k: f"{f['target'][0]}.{f['target'][1]}.{f['table']} "
                                f"({', '.join(sorted(c for c in f['columns'] if c)[:25])})"
                             for k, f in found.items()}
        except Exception:
            logger.info("UC table lookup for AI fix skipped for %s", name, exc_info=True)
    try:
        from ai_converter import ai_fix
        r = ai_fix(name, otype, src, code, problems, model=model, source_type=stype,
                   max_rounds=min(int(d.get("max_rounds") or 2), 2),
                   extra_check=extra_check, uc_tables=uc_tables)
    except Exception as e:
        logger.warning("AI fix failed for %s: %s", name, str(e)[:300])
        from ai_converter import short_error
        return jsonify({"success": False, "error": short_error(e)})
    if r.get("success"):
        try:
            static = nv.static_validate(name, otype, src, r["pyspark_code"], d.get("helper_code", "") or "",
                                        source_type=stype)
            if extra_check and static["checks"] and static["checks"][0]["status"] == nv.PASS:
                static["checks"].append(extra_check(static))
                static["status"] = nv.overall(static["checks"])
            r["validation"] = static
        except Exception:
            pass
        try:
            log_action("notebook_ai_fixed", "notebook", name[:200],
                       {"rounds": r.get("rounds"), "changed": r.get("changed"),
                        "remaining": len(r.get("remaining_issues") or [])})
        except Exception:
            pass
    return jsonify({"model": model, **r})


@validate_bp.route("/notebooks/validate/export", methods=["POST"])
@login_required
def validate_export():
    """Excel workbook of the validation results the Deploy page is showing."""
    d = request.get_json(force=True, silent=True) or {}
    results = d.get("results")
    if not isinstance(results, list) or not results:
        return jsonify({"success": False, "error": "Nothing to export — click Validate first."}), 400
    import validation_export
    try:
        data = validation_export.build_workbook(results, {
            "validated_at": str(d.get("validated_at") or "")[:40],
            "catalog": str(d.get("catalog") or "")[:200],
            "schema": str(d.get("schema") or "")[:200],
            "stale": bool(d.get("stale")),
        })
    except Exception as e:
        logger.exception("Validation export failed")
        return jsonify({"success": False, "error": f"Could not build the workbook: {str(e)[:300]}"}), 500
    try:
        log_action("validation_exported", "notebook", f"{len(results)} notebooks", {})
    except Exception:
        pass
    fname = "notebook_validation_" + time.strftime("%Y%m%d_%H%M") + ".xlsx"
    return Response(data, mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    headers={"Content-Disposition": f'attachment; filename="{fname}"', "Cache-Control": "no-store"})
