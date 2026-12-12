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

logger = get_logger(__name__)
validate_bp = Blueprint("validate", __name__, url_prefix="/api/v1")

_SOURCE_ROW_CAP = 100_000
_SQLSERVER_FAMILY = ("sqlserver", "azuresql", "synapse")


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

    results = []
    for o in objects:
        name = (o.get("name") or "").strip()
        try:
            r = nv.static_validate(name, o.get("object_type", ""), _source_sql_for(name, o.get("source_sql")),
                                   o.get("code", ""), helper)
            if check_catalog and r["checks"][0]["status"] == nv.PASS:
                r["checks"].append(nv.catalog_validate(r, catalog, schema, _catalog_query))
                r["status"] = nv.overall(r["checks"])
        except Exception as e:  # never let one object break the batch
            logger.exception("Validation crashed for %s", name)
            r = {"name": name, "object_type": o.get("object_type", ""), "status": nv.FAIL, "read_only": False,
                 "checks": [nv._chk("internal", "Validator", nv.FAIL, f"Validator error: {str(e)[:300]}")]}
        results.append(r)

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
    if stype not in _SQLSERVER_FAMILY:
        return None, (f"Source comparison needs a SQL Server / Azure SQL / Synapse source in Settings "
                      f"(current: {src.get('source_type') or 'none'}); only the Databricks side was run.")
    stmt, args = nv.source_exec_statement(name, object_type, static, params)
    if stmt is None:
        return None, args
    server = (src.get("server") or "").strip()
    database = (src.get("database") or "").strip()
    username = (src.get("username") or "").strip()
    if stype in ("azuresql", "synapse") and server and "." not in server:
        server += ".database.windows.net"
    from config_cache import get_source_password
    password = get_source_password(source_type=src.get("source_type", ""))
    from sql_pool import get_connection
    conn = get_connection(stype, server, database, username, password, timeout=20)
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
        cur.execute(stmt, tuple(args)) if args else cur.execute(stmt)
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
        return nv.profile_rows(cols, rows, capped), ""
    finally:
        try:
            conn.rollback()
        except Exception:
            pass
        try:
            conn.close()
        except Exception:
            pass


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

    static = nv.static_validate(name, otype, _source_sql_for(name, d.get("source_sql")), code, helper)
    if not static["read_only"]:
        return jsonify({"success": True, "skipped": True,
                        "reason": "Execution check only runs for read-only objects (no INSERT/UPDATE/MERGE/"
                                  "DELETE, nested EXEC or dynamic SQL on either side, no notebook writes)."})
    if static["status"] == nv.FAIL:
        return jsonify({"success": True, "skipped": True,
                        "reason": "Fix the failing static checks first — the notebook would fail at runtime."})
    need = nv.missing_param_values(static, params)
    if need:
        return jsonify({"success": True, "skipped": True, "needs_params": need,
                        "reason": "Enter values for parameters without a source default: " + ", ".join("@" + n for n in need)})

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
        up = conn.upload_notebook(nb_name, nv.build_harness(name, code, helper, table_map), path=folder)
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
                    "harness_path": path, "source_profile": src_profile, "source_message": src_msg})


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
        out = conn.get_run_output(int(run_id))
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
        static = nv.static_validate(name, d.get("object_type", ""), src, code, d.get("helper_code", ""))
        text, _ = _invoke_chat({"messages": nv.ai_review_messages(name, src, code, static), "max_tokens": 2048}, model,
                               feature="validate_review")
        review = nv.parse_ai_review(text)
        return jsonify({"success": True, "model": model, **review})
    except Exception as e:
        logger.warning("AI review failed for %s: %s", name, str(e)[:300])
        return jsonify({"success": False, "error": str(e)[:400]})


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
