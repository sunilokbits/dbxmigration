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


# Table sizes don't depend on the selected period: cache them so changing the filter (or reloading
# the page) doesn't re-run one or two DESCRIBE statements (~1 s each) per table. Refresh bypasses it.
_SIZE_TTL = 3600
_SIZE_CACHE: dict = {}          # lower(fqn) -> (ts, bytes | None)
_TTYPE: dict = {}               # lower(fqn) -> information_schema table_type
_NO_DETAIL = ("VIEW", "MATERIALIZED_VIEW", "METRIC_VIEW")      # DESCRIBE DETAIL always fails on these


def _table_bytes(uc, wh, fqn: str, errs: list | None = None, fresh_after: float = 0.0):
    k = fqn.lower()
    hit = _SIZE_CACHE.get(k)
    if hit and time.time() - hit[0] < _SIZE_TTL and hit[0] >= fresh_after:
        return hit[1]
    b = _table_bytes_uncached(uc, wh, fqn, errs)
    _SIZE_CACHE[k] = (time.time(), b)
    return b


def _table_bytes_uncached(uc, wh, fqn: str, errs: list | None = None):
    """Delta size of one table: DESCRIBE DETAIL, else DESCRIBE EXTENDED statistics
    (materialized views / streaming tables), else None."""
    if _TTYPE.get(fqn.lower(), "").upper() not in _NO_DETAIL:
        try:
            r = _rows(uc, f"DESCRIBE DETAIL {_q3(fqn)}", wh)
            if r and r[0].get("sizeInBytes") not in (None, ""):
                return int(float(r[0]["sizeInBytes"]))
        except Exception as e:
            if errs is not None:
                errs.append(f"{fqn}: {str(e)[:160]}")
    try:
        for r in _rows(uc, f"DESCRIBE TABLE EXTENDED {_q3(fqn)}", wh) or []:
            name = str(r.get("col_name") or "").strip().lower()
            if name in ("statistics", "size in bytes", "sizeinbytes"):
                m = re.search(r"(\d+)\s*bytes", str(r.get("data_type") or "")) or \
                    re.fullmatch(r"\s*(\d+)\s*", str(r.get("data_type") or ""))
                if m:
                    return int(m.group(1))
    except Exception as e:
        if errs is not None:
            errs.append(f"{fqn} (extended): {str(e)[:160]}")
    return None


def _locate_tables(uc, wh, names: list[str]) -> dict:
    """lower(table) -> [(fqn, layer)] found in Unity Catalog, Silver first."""
    if not names:
        return {}
    want = sorted({n.lower() for n in names if re.fullmatch(r"[\w-]+", n or "")})
    if not want:
        return {}
    inlist = ", ".join(f"'{n}'" for n in want + [f"silver_{n}" for n in want] + [f"bronze_{n}" for n in want])
    rows = _rows(uc, "SELECT table_catalog, table_schema, table_name, table_type "
                     "FROM system.information_schema.tables "
                     f"WHERE lower(table_name) IN ({inlist}) "
                     "AND table_catalog NOT IN ('system', '__databricks_internal') "
                     "AND table_schema <> 'information_schema'", wh) or []
    out: dict = {}
    for r in rows:
        tn = str(r.get("table_name") or "").lower()
        base = tn[7:] if tn.startswith(("silver_", "bronze_")) else tn
        cat_, sch_ = str(r.get("table_catalog") or ""), str(r.get("table_schema") or "")
        ttype = str(r.get("table_type") or "").upper()
        silverish = tn.startswith("silver_") or "silver" in cat_.lower() or "silver" in sch_.lower() \
            or ttype == "MATERIALIZED_VIEW"
        bronzeish = tn.startswith("bronze_") or "bronze" in cat_.lower() or ttype == "STREAMING_TABLE"
        layer = "silver" if silverish and not tn.startswith("bronze_") else ("bronze" if bronzeish else "other")
        fq = f"{cat_}.{sch_}.{r.get('table_name')}"
        _TTYPE[fq.lower()] = ttype
        out.setdefault(base, []).append((fq, layer))
    rank = {"silver": 0, "other": 1, "bronze": 2}
    for k in out:
        out[k].sort(key=lambda x: rank[x[1]])
    return out


def _sizes(uc, wh, cat, sch, listed_names: set, fresh_after: float = 0.0) -> tuple:
    """Migrated data size per table (Silver Delta size, Bronze as fallback); best effort, parallel.
    Returns (sizes, note, layer, layers) for fo.attach_size."""
    from concurrent.futures import ThreadPoolExecutor
    try:
        jobs = _rows(uc, fo.target_jobs_sql(cat, sch), wh) or []
    except Exception as e:
        return {}, ("" if _missing(e) else f"sizes unavailable ({str(e)[:120]})"), "Silver", None
    try:
        default_lm = (get_config().get("existing_setting") or {}).get("medallion_layer_mapping") or {}
    except Exception:
        default_lm = {}
    listed = listed_names
    if not listed:      # nothing loaded in the period -> no migrated size (never fall back to every table)
        return {}, "no tables loaded in this period", "Silver", None
    todo = [j for j in jobs if fo._tkey(j.get("full_table")) in listed][:200]
    short = lambda j: (j.get("table_name") or str(j.get("full_table") or "").split(".")[-1]).strip()
    errs: list = []
    located = True
    try:
        found = _locate_tables(uc, wh, [short(j) for j in todo])
    except Exception as e:
        found, located = {}, False
        errs.append(f"information_schema: {str(e)[:160]}")
    existing = {f.lower() for v in found.values() for f, _ in v}

    def one(j):
        t = short(j)
        cands = [(f, "silver") for f in fo.silver_candidates(t, j.get("target_config"), default_lm)]
        if located:     # don't spend a failing DESCRIBE (~1 s) on names that don't exist
            cands = [c for c in cands if c[0].lower() in existing]
        scope = fo.target_scope(j.get("target_config"), default_lm)
        # Same-named tables elsewhere (e.g. an unrelated silver_data.it.shipments) are not this job's output.
        cands += [c for c in found.get(t.lower(), []) if c[0] not in {x for x, _ in cands} and fo.in_scope(c[0], scope)]
        cands.sort(key=lambda c: {"silver": 0, "other": 1, "bronze": 2}[c[1]])
        for fqn, layer in cands:
            b = _table_bytes(uc, wh, fqn, errs, fresh_after)
            if b:
                return j.get("full_table"), b, layer
        return j.get("full_table"), None, None

    with ThreadPoolExecutor(max_workers=8) as ex:
        res = [r for r in ex.map(one, todo) if r[0]]
    sizes = {k: v for k, v, _ in res if v}
    layers = {l for _, v, l in res if v}
    missing = len(res) - len(sizes)
    note = []
    if missing:
        note.append(f"size unavailable for {missing} of {len(res)} table(s)")
        if errs:
            note.append("first error: " + errs[0])
        logger.info("FinOps sizes: %s", "; ".join(note)[:400])
    layer = ("Silver" if layers == {"silver"} or not layers else ("Bronze" if layers == {"bronze"} else "Silver/Bronze"))
    return sizes, "; ".join(note), layer, {k: l for k, v, l in res if v}


def _batch_rows(uc, wh, cat, sch, period) -> list:
    """Run windows for wall-clock batch time (tables run in parallel)."""
    try:
        return _rows(uc, fo.run_windows_sql(cat, sch, period), wh)
    except Exception:
        return []


def _volume_rows(uc, wh, cat, sch, period) -> tuple:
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
    return vol, cols, "; ".join(notes)


# While system.billing is denied, don't re-try it (pipelines API + a failing query) on every load.
# Kept in _CACHE (key ("billing_denied", host)) so clearing the cache clears it too.
_BILLING_RETRY = 1800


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

    from concurrent.futures import ThreadPoolExecutor
    billing = {"available": False, "error": "", "grant_sql": fo.GRANT_SQL}

    def main():
        if mode != "estimate":
            denied = _CACHE.get(("billing_denied", host))
            if denied and time.time() - denied[0] < _BILLING_RETRY and denied[0] >= fresh_after:
                billing["error"] = denied[1]["error"]
            else:
                try:
                    pipes = _migration_pipelines(host, token)
                    rows = _rows(uc, fo.billing_sql(fo.workspace_id_from_host(host), period, list(pipes)), wh)
                    billing["available"] = True
                    _CACHE.pop(("billing_denied", host), None)
                    return fo.summarize_billing(rows, period, pipes)
                except Exception as e:
                    billing["error"] = str(e)[:300]
                    if "PERMISSION" in billing["error"].upper() or "does not have" in billing["error"]:
                        _CACHE[("billing_denied", host)] = (time.time(), {"error": billing["error"]})
                    logger.info("FinOps: billing system tables unavailable, using estimate: %s", billing["error"][:150])
        try:
            rows = _rows(uc, fo.run_history_sql(cat, sch, period), wh)
        except Exception as e:
            if not _missing(e):
                raise
            rows = []           # no MetadataFlow run yet
        return fo.summarize_runs(rows, assumptions, period)

    # Independent statements run side by side (each costs ~1 s of warehouse round trip).
    with ThreadPoolExecutor(max_workers=5) as ex:
        f_main = ex.submit(main)
        f_vol = ex.submit(_volume_rows, uc, wh, cat, sch, period)
        f_batch = ex.submit(_batch_rows, uc, wh, cat, sch, period)
        f_ai = ex.submit(_ai_summary, uc, wh, cat, sch, period, assumptions)
        summary = f_main.result()
        vol, cols, vnote = f_vol.result()
        # Size only tables that actually ran / loaded in the selected period.
        listed = {fo._tkey(x.get("name")) for x in (summary.get("by_table_all") or summary.get("by_table") or [])}
        listed |= {fo._tkey(v.get("full_table")) for v in (vol or []) if v.get("full_table")}
        listed.discard("")
        f_size = ex.submit(_sizes, uc, wh, cat, sch, listed, fresh_after)
        fo.attach_volume(summary, vol, cols, vnote)
        sizes, snote, slayer, slayers = f_size.result()
        fo.attach_size(summary, sizes, snote, layer=slayer, layers=slayers)
        fo.attach_batch(summary, f_batch.result(), period.get("tz"))
        summary["ai"] = f_ai.result()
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
    period = fo.parse_period(src)
    mode = (src.get("mode") or "auto").lower()
    if period.get("windows"):
        mode = "estimate"           # billing is per day; batch-level cost comes from run history
    return period, mode, fo.clean_assumptions(src)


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
    if p.get("windows"):
        tag += f"_{len(p['windows'])}_batch" + ("es" if len(p["windows"]) > 1 else "")
    resp = send_file(io.BytesIO(data), as_attachment=True,
                     download_name=f"migration_finops_{tag}_{time.strftime('%Y%m%d')}.xlsx",
                     mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
    resp.headers["Cache-Control"] = "no-store"
    return resp


@finops_bp.route("/finops/batches", methods=["GET"])
@login_required
def finops_batches():
    """Every batch (group of parallel table jobs) in the date period, newest first."""
    try:
        period = fo.without_windows(fo.parse_period(request.args))
    except ValueError as e:
        return _json({"success": False, "error": str(e)}, 400)
    try:
        host, token, cat, sch = _ctx()
        key = ("batches", host, fo.period_key(period))
        hit = _cached(key, _fresh(request.args))
        if hit:
            return _json({"success": True, "batches": hit})
        uc = UnityCatalogExecutor(host, token, cat, sch)
        wh = _warehouse(uc)
        if not wh:
            raise RuntimeError("No SQL warehouse available.")
        try:
            rows = _rows(uc, fo.run_windows_sql(cat, sch, period), wh)
        except Exception as e:
            if not _missing(e):
                raise
            rows = []
        wins = fo.name_batches(fo.batch_windows(rows)["windows"], period.get("tz"))
        wins = sorted(wins, key=lambda w: w["start"], reverse=True)
        _CACHE[key] = (time.time(), wins)
        return _json({"success": True, "batches": wins})
    except Exception as e:
        logger.warning("FinOps batches failed: %s", str(e)[:300])
        return _json({"success": False, "error": str(e)[:400]})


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


# ── Cost Optimisation: six read-only agents ─────────────────────────────────
def _clusters(host, token) -> list:
    try:
        r = requests.get(f"{host}/api/2.1/clusters/list", headers={"Authorization": f"Bearer {token}"},
                         params={"page_size": 200}, timeout=20)
        if r.status_code != 200:
            r = requests.get(f"{host}/api/2.0/clusters/list", headers={"Authorization": f"Bearer {token}"}, timeout=20)
        return r.json().get("clusters", []) if r.status_code == 200 else []
    except Exception as e:
        logger.debug("Cost agents: clusters list failed: %s", str(e)[:150])
        return []


_LIT = re.compile(r"'(?:[^']|'')*'|\b\d+(?:\.\d+)?\b")


def _waker_key(q: dict) -> tuple:
    """What a query is, without data values: masked text (or statement type when the text is redacted),
    who ran it, the client that sent it, and a masked error."""
    txt = " ".join(str(q.get("query_text") or "").split())
    pat = "" if (not txt or "REDACTED" in txt.upper()) else _LIT.sub("?", txt)[:90]
    kind = str(q.get("statement_type") or "").upper()
    who = q.get("executed_as_user_name") or q.get("user_name") or "?"
    src = q.get("query_source") if isinstance(q.get("query_source"), dict) else {}
    client = q.get("client_application") or ", ".join(sorted(k for k, v in src.items() if v))[:60]
    err = _LIT.sub("?", " ".join(str(q.get("error_message") or "").split()))[:80]
    return (pat, kind, who, client, str(q.get("status") or "").upper(), err)


def _waker_label(k: tuple) -> str:
    pat, kind, who, client, status, err = k
    s = f"“{pat}”" if pat else (f"{kind} statement (text hidden by Databricks)" if kind else "query (text hidden)")
    s += f" by {who}"
    if client:
        s += f" via {client}"
    if status == "FAILED":
        s += f", failing: {err}" if err else ", failing"
    return s


def _cadence(starts: dict, k: tuple, slices: int) -> str:
    """Median gap between repeats of one pattern, measured inside each sampled slice."""
    gaps = []
    for i in range(slices):
        ms = sorted(starts.get((k, i)) or ())
        gaps += [b - a for a, b in zip(ms, ms[1:])]
    if len(gaps) < 2:
        return ""
    g = sorted(gaps)[len(gaps) // 2] / 1000
    return f", about every {g:.0f} s" if g < 120 else f", about every {g / 60:.0f} min"


def _warehouse_wakers(host, token, warehouse_ids, hours: int = 24, slices: int = 6) -> dict:
    """{warehouse_id: evidence} — what keeps each warehouse busy, sampled from query history in ``slices``
    equal time slices across the last ``hours`` so one recent burst can't hide an all-day pattern.
    Literals are masked so no data values are shown."""
    out = {}
    now_ms = int(time.time() * 1000)
    step = hours * 3600 * 1000 // slices
    for wid in list(warehouse_ids)[:3]:
        groups, starts, seen, total = {}, {}, {}, 0
        for i in range(slices):
            lo, hi = now_ms - (i + 1) * step, now_ms - i * step
            try:
                r = requests.get(f"{host}/api/2.0/sql/history/queries", headers={"Authorization": f"Bearer {token}"},
                                 params={"filter_by.warehouse_ids": wid, "max_results": 100,
                                         "filter_by.query_start_time_range.start_time_ms": lo,
                                         "filter_by.query_start_time_range.end_time_ms": hi}, timeout=20)
                if r.status_code != 200:
                    continue
                qs = r.json().get("res", []) or []
            except Exception as e:
                logger.debug("Cost agents: query history for %s failed: %s", wid, str(e)[:120])
                continue
            total += len(qs)
            for q in qs:
                k = _waker_key(q)
                groups[k] = groups.get(k, 0) + 1
                seen.setdefault(k, set()).add(i)
                if q.get("query_start_time_ms"):
                    starts.setdefault((k, i), set()).add(int(q["query_start_time_ms"]))
        if not total:
            continue
        # Rank by how many slices of the day a pattern shows up in, then by count.
        top = sorted(groups, key=lambda k: (-len(seen[k]), -groups[k]))[:2]
        out[wid] = (f"sampled {total} queries across {slices} × {hours // slices} h of the last {hours} h; top: "
                    + "; ".join(f"{groups[k]}× {_waker_label(k)} — in {len(seen[k])} of {slices} slices"
                                f"{_cadence(starts, k, slices)}" for k in top))
    return out


def _migration_fallback_rows(notes: list) -> tuple[list, dict | None]:
    """Without system.billing, feed the agents the migration estimate so they still work (clearly labelled)."""
    try:
        s = build_summary(fo.parse_period({"days": 60}), "auto", fo.clean_assumptions({}))
    except Exception as e:
        notes.append(f"Migration cost estimate unavailable too: {str(e)[:150]}")
        return [], None
    price = (s.get("assumptions") or {}).get("dbu_price") or fo.DEFAULT_ASSUMPTIONS["dbu_price"]
    rows = [{"d": x["date"], "product": "MIGRATION (estimate)", "sku": "estimate", "wtype": "job",
             "wid": "migration", "wname": "Migration Studio jobs", "cluster_id": None,
             "cost": x["cost"], "dbus": (x["cost"] or 0) / price} for x in s.get("by_day", [])]
    return rows, s


def _migration_start(fresh_after: float = 0.0):
    """First day a migration job ran (MIN(started_at) in wf_run_history), or None. One cheap query, cached."""
    import datetime as _dt
    host, token, cat, sch = _ctx()
    key = ("migration_start", host, cat, sch)
    hit = _cached(key, fresh_after)
    if hit:
        return hit.get("d")
    d = None
    try:
        fo._check_ident(cat, sch)
        uc = UnityCatalogExecutor(host, token, cat, sch)
        wh = _warehouse(uc)
        if wh:
            r = _rows(uc, f"SELECT CAST(MIN(to_date(started_at)) AS STRING) AS d FROM `{cat}`.`{sch}`.`wf_run_history`", wh)
            v = (r[0].get("d") if r else None) or ""
            d = _dt.date.fromisoformat(str(v)[:10]) if v else None
    except Exception as e:
        logger.debug("Cost agents: migration start unavailable: %s", str(e)[:150])
    _CACHE[key] = (time.time(), {"d": d})
    return d


def _opt_window(period: dict | None, today, fresh_after: float = 0.0):
    """(start, end, label, history_days) for the selected FinOps period."""
    import datetime as _dt
    import cost_agents as ca
    p = period or {"kind": "preset", "days": 30}
    if p.get("kind") == "custom":
        start, end = _dt.date.fromisoformat(p["start"]), _dt.date.fromisoformat(p["end"])
        lab = f"{start.isoformat()} to {end.isoformat()}"
    elif p.get("days"):
        start, end, lab = today - _dt.timedelta(days=int(p["days"]) - 1), today, f"last {int(p['days'])} days"
    else:
        start, end = _migration_start(fresh_after), today
        lab = "all time (migration to date)"
        if start is None:
            start, lab = today - _dt.timedelta(days=ca.MAX_HISTORY_DAYS - 1), "all time (available billing history)"
    oldest = today - _dt.timedelta(days=ca.MAX_HISTORY_DAYS - 1)
    start = max(start, oldest)
    end = max(start, min(end, today))
    return start, end, lab, max(ca.WINDOW_DAYS, (today - start).days + 1)


def build_optimisation(fresh_after: float = 0.0, dbu_price: float | None = None, period: dict | None = None) -> dict:
    import datetime as _dt
    import cost_agents as ca
    host, token, cat, sch = _ctx()
    dbu_price = float(dbu_price or fo.DEFAULT_ASSUMPTIONS["dbu_price"])
    today = _dt.date.today()
    p_start, p_end, p_label, hist = _opt_window(period, today, fresh_after)
    key = ("optimisation", host, round(dbu_price, 4), p_start.isoformat(), p_end.isoformat(), p_label)
    hit = _cached(key, fresh_after)
    if hit:
        return hit
    uc = UnityCatalogExecutor(host, token, cat, sch)
    wh_list = uc.list_warehouses().get("warehouses", [])
    wh = next((w["id"] for w in wh_list if w.get("state") == "RUNNING"), None) or (wh_list[0]["id"] if wh_list else None)
    if not wh:
        raise RuntimeError("No SQL warehouse available.")
    notes, source, migration, rows, used = [], "", None, None, None
    ws = fo.workspace_id_from_host(host)
    errors = []
    for table, priced in ca.BILLING_SOURCES:
        try:
            try:
                rows = _rows(uc, ca.billing_sql(ws, days=hist, table=table, priced=priced, dbu_price=dbu_price), wh)
            except Exception as e:
                if "UNRESOLVED" not in str(e).upper() and "FIELD" not in str(e).upper():
                    raise
                rows = _rows(uc, ca.billing_sql(ws, days=hist, minimal=True, table=table, priced=priced, dbu_price=dbu_price), wh)
            source = f"{table} (" + ("list price" if priced else f"DBUs × ${dbu_price:g}/DBU estimate") + ")"
            used = (table, priced)
            break
        except Exception as e:
            errors.append(f"{table}{'' if priced else ' (unpriced)'}: {str(e)[:140]}")
            rows = None
    if rows is None:
        notes.append("Workspace billing is not readable (system.billing or system.billing_by_principal) — agents "
                     "are using the migration cost estimate instead. " + errors[0][:200])
        source = "migration estimate (wf_run_history)"
        rows, migration = _migration_fallback_rows(notes)
    if rows is not None and "DBU estimate" in source:
        try:
            extra = [f"{float(r['qty']):,.0f} {r['unit']} of {str(r['product']).replace('_', ' ').lower()}"
                     for r in _rows(uc, ca.unpriced_units_sql(ws, table), wh) if float(r.get("qty") or 0) >= 1]
            if extra:
                notes.append("Not costed (not billed in DBUs, and list prices are not readable): "
                             + ", ".join(extra[:4]) + " in the last 30 days.")
        except Exception as e:
            logger.debug("Cost agents: unpriced units unavailable: %s", str(e)[:150])
    if rows is not None and "by_principal" in source:
        notes.append("Using system.billing_by_principal — the usage this account is allowed to see"
                     + ("" if "list price" in source else f", costed at ${dbu_price:g}/DBU (system.billing.list_prices "
                        "is not readable; set your contract price under Migration Costs → Assumptions)")
                     + ". Grant system.billing for the full workspace at list price.")
    util, util_src = {}, ""
    for table in ca.NODE_TIMELINE_TABLES:
        try:
            for r in _rows(uc, ca.utilization_sql(table), wh):
                util[r.get("cluster_id")] = {"cpu": float(r["cpu"]) if r.get("cpu") is not None else None,
                                             "mem": float(r["mem"]) if r.get("mem") is not None else None,
                                             "samples": int(r.get("samples") or 0)}
            util_src = table
            break
        except Exception as e:
            logger.debug("Cost agents: utilisation from %s unavailable: %s", table, str(e)[:150])
    if not util_src:
        notes.append("Cluster utilisation (system.compute or system.compute_by_principal node_timeline) is not "
                     "readable — oversizing is judged from configuration only.")
    if migration is None:
        try:
            migration = build_summary(fo.parse_period({"days": 30}), "auto", fo.clean_assumptions({}), fresh_after)
        except Exception:
            migration = None
    activity, wakers = None, {}
    if used:
        try:
            activity = _rows(uc, ca.activity_sql(ws, used[0], used[1], dbu_price), wh)
            busy = [a.get("rid") for a in activity if a.get("rtype") == "warehouse" and int(a.get("days") or 0)
                    and int(a.get("hours") or 0) / int(a["days"]) >= ca.ALWAYS_ON_HOURS]
            wakers = _warehouse_wakers(host, token, busy)
        except Exception as e:
            logger.debug("Cost agents: activity unavailable: %s", str(e)[:150])
    now = time.time()
    out = ca.run_all(rows, _clusters(host, token), wh_list, util, today, int(now * 1000), migration,
                     activity, wakers, (p_start, p_end, p_label))
    out.update({"source": source, "notes": notes, "rows": len(rows), "grant_sql": fo.GRANT_SQL + (
        "\n-- Cluster CPU / memory use (oversized-cluster detection)"
        "\nGRANT USE SCHEMA ON SCHEMA system.compute TO `<principal>`;"
        "\nGRANT SELECT ON TABLE system.compute.node_timeline TO `<principal>`;"
        "\n-- If system.compute is missing, an account admin enables it once:"
        "\n--   databricks system-schemas enable <metastore-id> compute"),
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)), "cached_at": now,
        "read_only": True, "utilisation_source": util_src, "dbu_price": dbu_price})
    _CACHE[key] = (now, out)
    return out


def _dbu_price(src):
    try:
        v = float(src.get("dbu_price") or 0)
        return v if 0.01 <= v <= 100 else None
    except (TypeError, ValueError):
        return None


@finops_bp.route("/finops/optimisation", methods=["GET"])
@login_required
def finops_optimisation():
    """Run the six read-only cost agents. ?days= | start=&end= picks the spend period; ?fresh=<epoch> recomputes."""
    try:
        period = fo.without_windows(fo.parse_period(request.args))
    except ValueError as e:
        return _json({"success": False, "error": str(e)}, 400)
    try:
        return _json({"success": True, **build_optimisation(_fresh(request.args), _dbu_price(request.args), period)})
    except Exception as e:
        logger.warning("Cost optimisation failed: %s", str(e)[:300])
        return _json({"success": False, "error": str(e)[:300]}, 500)


@finops_bp.route("/finops/optimisation/export.xlsx", methods=["GET"])
@login_required
def finops_optimisation_export():
    """The Cost Optimisation tab (same period and DBU price) as an Excel workbook."""
    import cost_agents as ca
    import xlsx_export
    try:
        period = fo.without_windows(fo.parse_period(request.args))
    except ValueError as e:
        return _json({"success": False, "error": str(e)}, 400)
    try:
        o = build_optimisation(_fresh(request.args), _dbu_price(request.args), period)
        data = xlsx_export.build_workbook(ca.optimisation_sheets(o))
    except Exception as e:
        logger.warning("Cost optimisation export failed: %s", str(e)[:300])
        return _json({"success": False, "error": str(e)[:300]}, 500)
    per = o.get("period") or {}
    tag = f"{per.get('start')}_to_{per.get('end')}" if per.get("start") else "period"
    resp = send_file(io.BytesIO(data), as_attachment=True,
                     download_name=f"cost_optimisation_{tag}_{time.strftime('%Y%m%d')}.xlsx",
                     mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
    resp.headers["Cache-Control"] = "no-store"
    return resp


@finops_bp.route("/export/xlsx", methods=["POST"])
@login_required
def export_xlsx():
    """Generic page export: {filename, sheets: [{name, headers, rows}]} -> .xlsx (the page sends what it shows)."""
    import xlsx_export
    d = request.get_json(silent=True) or {}
    sheets = d.get("sheets")
    if not isinstance(sheets, list) or not sheets:
        return _json({"success": False, "error": "Nothing to export."}, 400)
    try:
        data = xlsx_export.build_workbook([x for x in sheets if isinstance(x, dict)])
    except Exception as e:
        logger.warning("Excel export failed: %s", str(e)[:300])
        return _json({"success": False, "error": "Could not build the Excel file."}, 500)
    resp = send_file(io.BytesIO(data), as_attachment=True,
                     download_name=xlsx_export.safe_filename(d.get("filename"), "export_" + time.strftime("%Y%m%d_%H%M")),
                     mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
    resp.headers["Cache-Control"] = "no-store"
    return resp


@finops_bp.route("/finops/optimisation/report", methods=["POST"])
@login_required
def finops_optimisation_report():
    """Reporting Agent: executive cost report from the other five agents (AI, deterministic fallback)."""
    import cost_agents as ca
    import model_gateway
    d = request.get_json(silent=True) or {}
    try:
        o = build_optimisation(_fresh(d), _dbu_price(d), fo.without_windows(fo.parse_period(d)))
    except Exception as e:
        return _json({"success": False, "error": str(e)[:300]}, 500)
    per = o.get("period") or {}
    meta = {"source": o["source"], "generated_at": o["generated_at"], "notes": o["notes"], "totals": o["totals"],
            "period": {k: per.get(k) for k in ("label", "start", "end", "cost", "dbus", "by_product", "by_workload")}}
    q = str(d.get("question") or "").strip()[:800]
    models = model_gateway.chat_models()
    model = (d.get("model") or "").strip() or (models[0]["name"] if models else "databricks-claude-opus-5")
    user = ca.report_context(o["agents"], meta) + (f"\n\nThe reader asks: {q}\nAnswer it after the report." if q else "")
    try:
        out = model_gateway.invoke(model, {"messages": [{"role": "system", "content": ca.REPORT_SYSTEM},
                                                        {"role": "user", "content": user}],
                                           "max_tokens": 1800, "temperature": 0.2}, feature="cost_report", timeout=120)
        return _json({"success": True, "report": out["text"], "ai": True, "model": out["endpoint"],
                      "model_display": model_gateway.display_name(out["endpoint"]), "note": out.get("note", ""),
                      "tokens": (out.get("usage") or {}).get("total_tokens")})
    except (ValueError, model_gateway.ModelError) as e:
        logger.info("Cost report: model unavailable (%s), using deterministic report", str(e)[:150])
        return _json({"success": True, "report": ca.fallback_report(o["agents"], meta), "ai": False,
                      "note": "AI model unavailable — showing the rule-based report."})
