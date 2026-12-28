"""FinOps blueprint — cost of migration workloads (dashboard card, FinOps page, Genie).

  GET  /api/v1/finops/summary?days=30 | start=YYYY-MM-DD&end=YYYY-MM-DD
                              &mode=auto&dbu_price=0.45&dbus_per_hour=4&refresh=1&fresh=<epoch>
  GET  /api/v1/finops/export.xlsx   same parameters as /summary, Excel download
  POST /api/v1/finops/ask      {question, endpoint?, messages?, days? | start?+end?, fresh?, ...assumptions}
  POST /api/v1/finops/estimate {tables, gb, gb_mode, source, load_type, sql_objects, questions, ...assumptions}

``mode=auto`` uses system.billing when the caller can read it and falls back
to an estimate from wf_run_history otherwise (see finops.py).

Caching: summaries are cached per (host, period, mode, assumptions) for 5
minutes *per worker process*. ``fresh=<epoch seconds>`` (sent by the page
after Refresh, and with every Genie question) makes any entry older than that
moment a miss, so another worker's stale copy can never answer for a period
the user just refreshed.
"""
import io
import re
import time

import requests
from flask import Blueprint, request, jsonify, send_file

from .auth import login_required
from log_config import get_logger
from config_cache import get_config, get_databricks_token
from unity_catalog_executor import UnityCatalogExecutor
import finops as fo
import ai_usage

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


def _missing(e: Exception) -> bool:
    msg = str(e)
    return "TABLE_OR_VIEW_NOT_FOUND" in msg or "cannot be found" in msg


def _cached(key, fresh_after: float):
    hit = _CACHE.get(key)
    if hit and time.time() - hit[0] < _TTL and hit[0] >= fresh_after:
        return hit[1]
    return None


def _ctx():
    cfg = get_config()
    host = (cfg.get("databricks_host") or "").rstrip("/")
    token = get_databricks_token()
    if not host or not token:
        raise RuntimeError("Databricks is not configured (Settings → deployconfig.json).")
    cat = cfg.get("metadata_catalog", "admin_source") or "admin_source"
    sch = cfg.get("metadata_schema", "configtables") or "configtables"
    return host, token, cat, sch


def _ai_summary(uc, wh, cat, sch, period, assumptions) -> dict:
    """Measured AI token usage for the period: the usage log table, else this process's counters."""
    try:
        rows = _rows(uc, fo.ai_usage_sql(cat, sch, period), wh)
        return fo.summarize_ai(rows, assumptions, f"{cat}.{sch}.{ai_usage.TABLE}")
    except Exception as e:
        mem = ai_usage.in_memory()
        note = ("No AI usage log yet — showing calls seen by this app instance since "
                f"{mem['since']}." if _missing(e) else f"AI usage log unreadable ({str(e)[:120]}).")
        return fo.summarize_ai(mem["rows"], assumptions, "app memory (since restart)", note)


def _q3(fqn: str) -> str:
    return ".".join(f"`{x}`" for x in fqn.split("."))


def _table_bytes(uc, wh, fqn: str):
    """Delta size of one table; DESCRIBE DETAIL, else DESCRIBE EXTENDED statistics (MVs)."""
    try:
        r = _rows(uc, f"DESCRIBE DETAIL {_q3(fqn)}", wh)
        if r and r[0].get("sizeInBytes") not in (None, ""):
            return int(float(r[0]["sizeInBytes"]))
    except Exception:
        pass
    try:
        for r in _rows(uc, f"DESCRIBE TABLE EXTENDED {_q3(fqn)}", wh) or []:
            if str(r.get("col_name") or "").strip().lower() == "statistics":
                m = re.search(r"(\d+)\s*bytes", str(r.get("data_type") or ""))
                if m:
                    return int(m.group(1))
    except Exception:
        pass
    return None


def _sizes(uc, wh, cat, sch, summary) -> None:
    """Silver Delta size per migrated table (best effort, parallel)."""
    from concurrent.futures import ThreadPoolExecutor
    try:
        jobs = _rows(uc, fo.target_jobs_sql(cat, sch), wh) or []
    except Exception as e:
        fo.attach_size(summary, {}, "" if _missing(e) else f"sizes unavailable ({str(e)[:120]})")
        return
    try:
        default_lm = (get_config().get("existing_setting") or {}).get("medallion_layer_mapping") or {}
    except Exception:
        default_lm = {}
    listed = {fo._tkey(x.get("name")) for x in (summary.get("by_table_all") or summary.get("by_table") or [])}
    todo = [j for j in jobs if not listed or fo._tkey(j.get("full_table")) in listed][:200]

    def one(j):
        for fqn in fo.silver_candidates(j.get("table_name") or str(j.get("full_table") or "").split(".")[-1],
                                        j.get("target_config"), default_lm):
            b = _table_bytes(uc, wh, fqn)
            if b is not None:
                return j.get("full_table"), b
        return j.get("full_table"), None

    with ThreadPoolExecutor(max_workers=8) as ex:
        sizes = {k: v for k, v in ex.map(one, todo) if k}
    missing = [k for k, v in sizes.items() if not v]
    fo.attach_size(summary, {k: v for k, v in sizes.items() if v},
                   f"no Silver table found for {len(missing)} table(s)" if missing else "")


def _batch(uc, wh, cat, sch, period, summary) -> None:
    """Wall-clock batch time from run windows (tables run in parallel)."""
    try:
        rows = _rows(uc, fo.run_windows_sql(cat, sch, period), wh)
    except Exception:
        rows = []
    fo.attach_batch(summary, rows)


def _volume(uc, wh, cat, sch, period, summary) -> None:
    """Rows migrated (run history) and columns (saved source discovery); best effort."""
    vol, cols, notes = [], [], []
    try:
        vol = _rows(uc, fo.volume_sql(cat, sch, period), wh)
    except Exception as e:
        if not _missing(e):
            notes.append(f"rows unavailable ({str(e)[:120]})")
    try:
        cols = _rows(uc, fo.columns_sql(cat, sch), wh)
    except Exception as e:
        notes.append("no saved source discovery, so column counts are unavailable" if _missing(e)
                     else f"columns unavailable ({str(e)[:120]})")
    fo.attach_volume(summary, vol, cols, "; ".join(notes))


def build_summary(period, mode: str, assumptions: dict, fresh_after: float = 0.0) -> dict:
    period = fo._as_period(period)
    host, token, cat, sch = _ctx()
    key = ("summary", host, fo.period_key(period), mode, tuple(sorted(assumptions.items())))
    hit = _cached(key, fresh_after)
    if hit:
        return hit

    uc = UnityCatalogExecutor(host, token, cat, sch)
    wh = _warehouse(uc)
    if not wh:
        raise RuntimeError("No SQL warehouse available.")

    billing = {"available": False, "error": "", "grant_sql": fo.GRANT_SQL}
    summary = None
    if mode != "estimate":
        try:
            pipes = _migration_pipelines(host, token)
            rows = _rows(uc, fo.billing_sql(fo.workspace_id_from_host(host), period, list(pipes)), wh)
            billing["available"] = True
            summary = fo.summarize_billing(rows, period, pipes)
        except Exception as e:
            billing["error"] = str(e)[:300]
            logger.info("FinOps: billing system tables unavailable, using estimate: %s", billing["error"][:150])
    if summary is None:
        try:
            rows = _rows(uc, fo.run_history_sql(cat, sch, period), wh)
        except Exception as e:
            if _missing(e):
                rows = []           # no MetadataFlow run yet
            else:
                raise
        summary = fo.summarize_runs(rows, assumptions, period)
    _volume(uc, wh, cat, sch, period, summary)
    _sizes(uc, wh, cat, sch, summary)
    _batch(uc, wh, cat, sch, period, summary)
    summary["ai"] = _ai_summary(uc, wh, cat, sch, period, assumptions)
    summary["billing_access"] = billing
    summary["source"] = f"{cat}.{sch}.wf_run_history" if summary["mode"] == "estimate" else "system.billing.usage"
    now = time.time()
    summary["generated_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now))
    summary["cached_at"] = now          # server clock; the page sends it back as ``fresh`` after a Refresh
    _CACHE[key] = (now, summary)
    return summary


def build_calibration(fresh_after: float = 0.0) -> dict:
    """All-time run-history calibration for the estimator (defaults when unreadable)."""
    try:
        host, token, cat, sch = _ctx()
    except Exception as e:
        return dict(fo.build_calibration([]), error=str(e)[:200])
    key = ("calibration", host, cat, sch)
    hit = _cached(key, fresh_after)
    if hit:
        return hit
    uc = UnityCatalogExecutor(host, token, cat, sch)
    err, rows, ai_rows = "", [], []
    try:
        wh = _warehouse(uc)
        if not wh:
            raise RuntimeError("No SQL warehouse available.")
        try:
            rows = _rows(uc, fo.calibration_sql(cat, sch), wh)
        except Exception as e:
            if not _missing(e):
                raise
        try:
            ai_rows = _rows(uc, fo.ai_usage_sql(cat, sch, 0), wh)
        except Exception:
            ai_rows = ai_usage.in_memory()["rows"]
    except Exception as e:
        err = str(e)[:200]
        logger.info("FinOps estimator: calibration unavailable, using defaults: %s", err)
    cal = fo.build_calibration(rows, ai_rows)
    cal["source"] = f"{cat}.{sch}.wf_run_history"
    cal["error"] = err
    if not err:
        _CACHE[key] = (time.time(), cal)
    return cal


def _fresh(src) -> float:
    try:
        return min(float(src.get("fresh") or 0), time.time())
    except (TypeError, ValueError):
        return 0.0


def _params(src: dict):
    return (fo.parse_period(src),
            (src.get("mode") or "auto").lower(),
            fo.clean_assumptions(src))


def _json(payload, status=200):
    resp = jsonify(payload)
    resp.status_code = status
    resp.headers["Cache-Control"] = "no-store"
    return resp


@finops_bp.route("/finops/summary", methods=["GET"])
@login_required
def finops_summary():
    try:
        period, mode, a = _params(request.args)
    except ValueError as e:
        return _json({"success": False, "error": str(e)}, 400)
    fresh = _fresh(request.args)
    if request.args.get("refresh"):
        fresh = time.time()
    try:
        return _json({"success": True, **build_summary(period, mode, a, fresh)})
    except Exception as e:
        logger.warning("FinOps summary failed: %s", str(e)[:300])
        return _json({"success": False, "error": str(e)[:400]})


@finops_bp.route("/finops/export.xlsx", methods=["GET"])
@login_required
def finops_export():
    """Same period/mode/assumptions as /finops/summary, as an Excel workbook."""
    try:
        period, mode, a = _params(request.args)
    except ValueError as e:
        return _json({"success": False, "error": str(e)}, 400)
    try:
        summary = build_summary(period, mode, a, _fresh(request.args))
        data = fo.summary_to_xlsx(summary)
    except Exception as e:
        logger.warning("FinOps export failed: %s", str(e)[:300])
        return _json({"success": False, "error": str(e)[:400]}, 500)
    p = summary.get("period") or {}
    tag = (f"{p.get('start')}_to_{p.get('end')}" if p.get("kind") == "custom"
           else (f"last_{p.get('days')}_days" if p.get("days") else "all_time"))
    resp = send_file(io.BytesIO(data), as_attachment=True,
                     download_name=f"migration_finops_{tag}_{time.strftime('%Y%m%d')}.xlsx",
                     mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
    resp.headers["Cache-Control"] = "no-store"
    return resp


@finops_bp.route("/finops/estimate", methods=["POST"])
@login_required
def finops_estimate():
    d = request.get_json(silent=True) or {}
    cal = build_calibration(_fresh(d))
    est = fo.estimate_workload(d, cal, d)
    est["calibration"] = {k: cal.get(k) for k in ("measured", "successful_runs", "failed_share", "rows_per_hour",
                                                   "table_hours", "stages", "source", "error")}
    return _json({"success": True, **est})


@finops_bp.route("/finops/ask", methods=["POST"])
@login_required
def finops_ask():
    d = request.get_json(silent=True) or {}
    q = (d.get("question") or "").strip()
    if not q:
        return _json({"success": False, "error": "question is required"}, 400)
    if not fo.is_cost_question(q) and not d.get("force"):
        return _json({"success": True, "handled": False})
    try:
        period, mode, a = _params(d)
    except ValueError as e:
        return _json({"success": True, "handled": True, "answer": f"The selected date range is invalid: {e}", "mode": None})
    try:
        s = build_summary(period, mode, a, _fresh(d))
    except Exception as e:
        return _json({"success": True, "handled": True, "answer":
                      f"I couldn't load migration cost data: {str(e)[:300]}", "mode": None})
    model = (d.get("endpoint") or "databricks-claude-sonnet-5").strip()
    history = [m for m in (d.get("messages") or [])[-6:]
               if isinstance(m, dict) and m.get("role") in ("user", "assistant") and m.get("content")]
    system = fo.FINOPS_SYSTEM_PROMPT + "\n\n" + fo.period_instruction(s) + "\n\n" + fo.chat_context(s)
    msgs = [{"role": "system", "content": system},
            *[{"role": m["role"], "content": str(m["content"])[:4000]} for m in history],
            {"role": "user", "content": f"[Selected period: {s['period_label']}] {q}"}]
    try:
        from ai_converter import _invoke_chat
        text, _ = _invoke_chat({"messages": msgs, "max_tokens": 1200}, model, feature="finops_chat")
        answer, used = (text or "").strip() or fo.fallback_answer(q, s), model
    except Exception as e:
        logger.info("FinOps ask: model call failed (%s), using fallback", str(e)[:150])
        answer, used = fo.fallback_answer(q, s), None
    return _json({"success": True, "handled": True, "answer": answer, "mode": s["mode"],
                  "model": used, "totals": s["totals"], "period": s["period"], "period_label": s["period_label"]})
