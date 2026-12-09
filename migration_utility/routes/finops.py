"""FinOps blueprint — cost of migration workloads (dashboard card, FinOps page, Genie).

  GET  /api/v1/finops/summary?days=30&mode=auto&dbu_price=0.45&dbus_per_hour=4
  POST /api/v1/finops/ask   {question, endpoint?, messages?, days?, dbu_price?, dbus_per_hour?}

``mode=auto`` uses system.billing when the caller can read it and falls back
to an estimate from wf_run_history otherwise (see finops.py).
"""
import time

import requests
from flask import Blueprint, request, jsonify

from .auth import login_required
from log_config import get_logger
from config_cache import get_config, get_databricks_token
from unity_catalog_executor import UnityCatalogExecutor
import finops as fo

logger = get_logger(__name__)
finops_bp = Blueprint("finops", __name__, url_prefix="/api/v1")

_CACHE: dict = {}
_TTL = 300


def _rows(uc, sql, wh_id):
    from routes.reports import _uc_run_statement
    return _uc_run_statement(uc, sql, wh_id, wait_timeout="30s")


def _warehouse(uc):
    whs = uc.list_warehouses().get("warehouses", [])
    wh = next((w["id"] for w in whs if w.get("state") == "RUNNING"), None)
    return wh or (whs[0].get("id") if whs else None)


def _migration_pipelines(host, token) -> dict:
    """{pipeline_id: name} for SDP pipelines created by the app (best effort)."""
    out, page = {}, None
    try:
        for _ in range(10):
            params = {"max_results": 100, "filter": f"name LIKE '{fo.JOB_PREFIX}%'"}
            if page:
                params["page_token"] = page
            r = requests.get(f"{host}/api/2.0/pipelines", params=params,
                             headers={"Authorization": f"Bearer {token}"}, timeout=20)
            if r.status_code != 200:
                break
            j = r.json()
            for p in j.get("statuses", []):
                out[p.get("pipeline_id")] = p.get("name", "")
            page = j.get("next_page_token")
            if not page:
                break
    except Exception as e:
        logger.debug("FinOps: listing pipelines failed: %s", str(e)[:200])
    return out


def build_summary(days: int, mode: str, assumptions: dict) -> dict:
    cfg = get_config()
    host = (cfg.get("databricks_host") or "").rstrip("/")
    token = get_databricks_token()
    if not host or not token:
        raise RuntimeError("Databricks is not configured (Settings → deployconfig.json).")
    key = (host, days, mode, tuple(sorted(assumptions.items())))
    hit = _CACHE.get(key)
    if hit and time.time() - hit[0] < _TTL:
        return hit[1]

    cat = cfg.get("metadata_catalog", "admin_source") or "admin_source"
    sch = cfg.get("metadata_schema", "configtables") or "configtables"
    uc = UnityCatalogExecutor(host, token, cat, sch)
    wh = _warehouse(uc)
    if not wh:
        raise RuntimeError("No SQL warehouse available.")

    billing = {"available": False, "error": "", "grant_sql": fo.GRANT_SQL}
    summary = None
    if mode != "estimate":
        try:
            pipes = _migration_pipelines(host, token)
            rows = _rows(uc, fo.billing_sql(fo.workspace_id_from_host(host), days, list(pipes)), wh)
            billing["available"] = True
            summary = fo.summarize_billing(rows, days, pipes)
        except Exception as e:
            billing["error"] = str(e)[:300]
            logger.info("FinOps: billing system tables unavailable, using estimate: %s", billing["error"][:150])
    if summary is None:
        try:
            rows = _rows(uc, fo.run_history_sql(cat, sch, days), wh)
        except Exception as e:
            msg = str(e)
            if "TABLE_OR_VIEW_NOT_FOUND" in msg or "cannot be found" in msg:
                rows = []           # no MetadataFlow run yet
            else:
                raise
        summary = fo.summarize_runs(rows, assumptions, days)
    summary["billing_access"] = billing
    summary["source"] = f"{cat}.{sch}.wf_run_history" if summary["mode"] == "estimate" else "system.billing.usage"
    summary["generated_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    _CACHE[key] = (time.time(), summary)
    return summary


def _params(src: dict):
    return (fo.clamp_days(src.get("days", 0)),
            (src.get("mode") or "auto").lower(),
            fo.clean_assumptions(src))


@finops_bp.route("/finops/summary", methods=["GET"])
@login_required
def finops_summary():
    days, mode, a = _params(request.args)
    if request.args.get("refresh"):
        _CACHE.clear()
    try:
        return jsonify({"success": True, **build_summary(days, mode, a)})
    except Exception as e:
        logger.warning("FinOps summary failed: %s", str(e)[:300])
        return jsonify({"success": False, "error": str(e)[:400]})


@finops_bp.route("/finops/ask", methods=["POST"])
@login_required
def finops_ask():
    d = request.get_json(silent=True) or {}
    q = (d.get("question") or "").strip()
    if not q:
        return jsonify({"success": False, "error": "question is required"}), 400
    if not fo.is_cost_question(q) and not d.get("force"):
        return jsonify({"success": True, "handled": False})
    days, mode, a = _params(d)
    try:
        s = build_summary(days, mode, a)
    except Exception as e:
        return jsonify({"success": True, "handled": True, "answer":
                        f"I couldn't load migration cost data: {str(e)[:300]}", "mode": None})
    model = (d.get("endpoint") or "databricks-claude-sonnet-5").strip()
    history = [m for m in (d.get("messages") or [])[-6:]
               if isinstance(m, dict) and m.get("role") in ("user", "assistant") and m.get("content")]
    msgs = [{"role": "system", "content": fo.FINOPS_SYSTEM_PROMPT + "\n\n" + fo.chat_context(s)},
            *[{"role": m["role"], "content": str(m["content"])[:4000]} for m in history],
            {"role": "user", "content": q}]
    try:
        from ai_converter import _invoke_chat
        text, _ = _invoke_chat({"messages": msgs, "max_tokens": 1200}, model)
        answer, used = (text or "").strip() or fo.fallback_answer(q, s), model
    except Exception as e:
        logger.info("FinOps ask: model call failed (%s), using fallback", str(e)[:150])
        answer, used = fo.fallback_answer(q, s), None
    return jsonify({"success": True, "handled": True, "answer": answer, "mode": s["mode"],
                    "model": used, "totals": s["totals"]})
