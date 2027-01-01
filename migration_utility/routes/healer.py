"""Healer blueprint — self-healing bot endpoints."""
from flask import Blueprint, request, jsonify
import os, json, time, requests as req

from .auth import login_required
from log_config import get_logger
from config_cache import get_config, get_databricks_token, get_source_password
from databricks_connector import DatabricksConnector
import self_healing_bot as healer
import job_diagnostics as jd
from keyvault_helper import is_masked
from security import stored_databricks_token_for

logger = get_logger(__name__)
healer_bp = Blueprint("healer", __name__, url_prefix="/api/v1")


@healer_bp.route("/healer/health-check", methods=["POST"])
@login_required
def healer_health_check():
    try:
        d = request.get_json() or {}
        host = d.get("host", "").strip()
        token = d.get("token", "").strip()
        if not host or not token or is_masked(token):
            cfg = get_config()
            host = host or cfg.get("databricks_host", "").rstrip("/")
            token = stored_databricks_token_for(host)
        connector = DatabricksConnector(host, token) if host and token else None
        server = d.get("server", "").strip()
        if not server:
            cfg = get_config()
            src_cfg = cfg.get("source", {})
            server = src_cfg.get("server", "")
            if server:
                d = {
                    "source_type": src_cfg.get("source_type", "sqlserver"),
                    "server": server, "database": src_cfg.get("database", ""),
                    "username": src_cfg.get("username", ""),
                    "password": get_source_password(),
                }
        source_config = {
            "source_type": d.get("source_type", "sqlserver"),
            "server": d.get("server", "").strip(),
            "database": d.get("database", "").strip(),
            "username": d.get("username", "").strip(),
            "password": d.get("password", ""),
        } if d.get("server") else None
        result = healer.run_health_check(connector=connector, host=host,
                                          token=token, source_config=source_config)
        return jsonify(result)
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500


@healer_bp.route("/healer/diagnose", methods=["POST"])
@login_required
def healer_diagnose():
    try:
        d = request.get_json() or {}
        error_text = d.get("error_text", "").strip()
        context = d.get("context", {})
        if not error_text:
            return jsonify({"success": False, "error": "error_text is required"}), 400
        return jsonify({"success": True, **healer.diagnose_error(error_text, context)})
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500


@healer_bp.route("/healer/heal", methods=["POST"])
@login_required
def healer_heal():
    try:
        d = request.get_json() or {}
        action = d.get("action", "notify")
        host = d.get("host", "").strip()
        token = d.get("token", "").strip()
        if not token or is_masked(token):
            token = stored_databricks_token_for(host)
        if not host:
            cfg = get_config()
            host = cfg.get("databricks_host", "").rstrip("/")
        context = d.get("context", {})
        connector = DatabricksConnector(host, token) if host and token else None
        return jsonify({"success": True, **healer.execute_heal(action, connector=connector, context=context)})
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500


@healer_bp.route("/healer/monitor/start", methods=["POST"])
@login_required
def healer_monitor_start():
    try:
        d = request.get_json() or {}
        run_id = d.get("run_id")
        host = d.get("host", "").strip()
        token = d.get("token", "").strip()
        if not token or is_masked(token):
            token = stored_databricks_token_for(host)
        if not host:
            cfg = get_config()
            host = cfg.get("databricks_host", "").rstrip("/")
        auto_heal = d.get("auto_heal", True)
        if not run_id:
            return jsonify({"success": False, "error": "run_id is required"}), 400
        connector = DatabricksConnector(host, token) if host and token else None
        return jsonify(healer.start_monitor(int(run_id), connector=connector, auto_heal=auto_heal))
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500


@healer_bp.route("/healer/monitor/check/<monitor_id>", methods=["POST"])
@login_required
def healer_monitor_check(monitor_id):
    try:
        d = request.get_json() or {}
        host = d.get("host", "").strip()
        token = d.get("token", "").strip()
        if not token or is_masked(token):
            token = stored_databricks_token_for(host)
        if not host:
            cfg = get_config()
            host = cfg.get("databricks_host", "").rstrip("/")
        connector = DatabricksConnector(host, token) if host and token else None
        return jsonify(healer.check_monitor(monitor_id, connector=connector))
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500


@healer_bp.route("/healer/monitors", methods=["GET"])
@login_required
def healer_list_monitors():
    return jsonify({"success": True, "monitors": healer.list_monitors()})


@healer_bp.route("/healer/recent-runs", methods=["GET"])
@login_required
def healer_recent_runs():
    try:
        cfg = get_config()
        host = cfg.get("databricks_host", "").rstrip("/")
        token = get_databricks_token()
        if not host or not token:
            return jsonify({"success": False, "error": "Databricks not configured"}), 400
        resp = req.get(
            f"{host}/api/2.1/jobs/runs/list",
            headers={"Authorization": f"Bearer {token}"},
            params={"limit": 25, "expand_tasks": "false"}, timeout=15,
        )
        if resp.status_code != 200:
            return jsonify({"success": False, "error": f"Databricks API: {resp.text[:200]}"}), 500
        data = resp.json()
        runs = []
        for r in data.get("runs", []):
            state = r.get("state", {})
            runs.append({
                "run_id": r.get("run_id"), "run_name": r.get("run_name", ""),
                "job_id": r.get("job_id"), "life_cycle": state.get("life_cycle_state", ""),
                "result_state": state.get("result_state", ""),
                "start_time": r.get("start_time"), "end_time": r.get("end_time"),
            })
        return jsonify({"success": True, "runs": runs})
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500


@healer_bp.route("/healer/monitor/stop/<monitor_id>", methods=["POST"])
@login_required
def healer_monitor_stop(monitor_id):
    return jsonify(healer.stop_monitor(monitor_id))


@healer_bp.route("/healer/restore-point", methods=["POST"])
@login_required
def healer_create_restore_point():
    try:
        d = request.get_json() or {}
        key = d.get("key", f"rp_{int(time.time())}")
        metadata = d.get("metadata", {})
        return jsonify(healer.create_restore_point(key, metadata))
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500


@healer_bp.route("/healer/restore-points", methods=["GET"])
@login_required
def healer_list_restore_points():
    return jsonify({"success": True, "restore_points": healer.list_restore_points()})


@healer_bp.route("/healer/restore-point/<key>", methods=["DELETE"])
@login_required
def healer_delete_restore_point(key):
    return jsonify(healer.delete_restore_point(key))


@healer_bp.route("/healer/rules", methods=["GET"])
@login_required
def healer_get_rules():
    return jsonify({"success": True, "rules": healer.get_rules()})


@healer_bp.route("/healer/rules/toggle", methods=["POST"])
@login_required
def healer_toggle_rule():
    d = request.get_json() or {}
    return jsonify(healer.toggle_rule(d.get("rule_id"), d.get("enabled", True)))


@healer_bp.route("/healer/rules/add", methods=["POST"])
@login_required
def healer_add_rule():
    d = request.get_json() or {}
    return jsonify(healer.add_rule(
        name=d.get("name", "Custom Rule"), category=d.get("category", "GENERIC_ERROR"),
        action=d.get("action", "retry"), max_retries=d.get("max_retries", 3),
        description=d.get("description", ""),
    ))


@healer_bp.route("/healer/history", methods=["GET"])
@login_required
def healer_history():
    limit = request.args.get("limit", 50, type=int)
    severity = request.args.get("severity", None)
    return jsonify({"success": True, "history": healer.get_history(limit, severity)})


@healer_bp.route("/healer/history/clear", methods=["POST"])
@login_required
def healer_clear_history():
    return jsonify(healer.clear_history())


@healer_bp.route("/healer/stats", methods=["GET"])
@login_required
def healer_stats():
    return jsonify({"success": True, **healer.get_stats()})


# ── Job diagnostics (status filters, root cause, repair/cancel) ───────────────
def _jd_client():
    cfg = get_config()
    host = cfg.get("databricks_host", "").rstrip("/")
    token = get_databricks_token()
    if not host or not token:
        raise RuntimeError("Databricks not configured")
    return jd.Client(host, token)


def _audit(action, run_id, details=None):
    try:
        from audit import log_action
        log_action(action, "job_run", str(run_id), details or {})
    except Exception:
        pass


@healer_bp.route("/healer/runs", methods=["GET"])
@login_required
def healer_runs():
    """Job runs with status filter: ?status=all|failed|success|running|canceled&days=7&q=&migration_only=1"""
    status = (request.args.get("status") or "all").lower()
    if status not in jd.STATUS_FILTERS:
        return jsonify({"success": False, "error": "invalid status"}), 400
    try:
        days = max(0, min(int(request.args.get("days") or 7), 60))
        limit = max(25, min(int(request.args.get("limit") or 150), 500))
        start_ms = int(request.args.get("start_ms") or 0) or None      # custom range (browser-local day bounds)
        end_ms = int(request.args.get("end_ms") or 0) or None
    except ValueError:
        return jsonify({"success": False, "error": "invalid days/limit/range"}), 400
    if start_ms and end_ms and end_ms < start_ms:
        return jsonify({"success": False, "error": "The end date is before the start date."}), 400
    if start_ms:
        limit = max(limit, 500)          # a custom range can span many runs
    try:
        c = _jd_client()
        runs = [jd.slim_run(r, c.host) for r in c.list_runs(days=days, limit=limit, start_ms=start_ms, end_ms=end_ms)]
        mig = request.args.get("migration_only") in ("1", "true")
        scoped = jd.filter_runs(runs, "all", request.args.get("q", ""), mig)
        return jsonify({"success": True, "summary": jd.summarize_runs(scoped),
                        "runs": jd.filter_runs(scoped, status), "days": days})
    except Exception as e:
        return jsonify({"success": False, "error": str(e)[:300]}), 500


@healer_bp.route("/healer/runs/<int:run_id>/diagnosis", methods=["GET"])
@login_required
def healer_run_diagnosis(run_id):
    try:
        d = _jd_client().diagnose(run_id)
        rc = d.get("root_cause")
        if rc:
            try:
                healer._log_event("DIAGNOSIS", healer.Severity(rc["severity"]) if rc["severity"] in
                                  [s.value for s in healer.Severity] else healer.Severity.ERROR,
                                  f"Run {run_id}: {rc.get('summary', rc.get('title'))}",
                                  details={"run_id": run_id, "category": rc.get("category")})
            except Exception:
                pass
        return jsonify({"success": True, **d})
    except Exception as e:
        return jsonify({"success": False, "error": str(e)[:300]}), 500


@healer_bp.route("/healer/runs/<int:run_id>/repair", methods=["POST"])
@login_required
def healer_run_repair(run_id):
    try:
        r = _jd_client().repair(run_id)
        _audit("job_run_repaired", run_id, {"repair_id": r.get("repair_id")})
        try:
            healer._log_event("HEAL", healer.Severity.INFO, f"Repair started for run {run_id} (failed tasks re-run)",
                              details={"run_id": run_id, "repair_id": r.get("repair_id")})
        except Exception:
            pass
        return jsonify({"success": True, "repair_id": r.get("repair_id")})
    except Exception as e:
        return jsonify({"success": False, "error": str(e)[:300]}), 500


@healer_bp.route("/healer/runs/<int:run_id>/cancel", methods=["POST"])
@login_required
def healer_run_cancel(run_id):
    try:
        _jd_client().cancel(run_id)
        _audit("job_run_canceled", run_id)
        return jsonify({"success": True})
    except Exception as e:
        return jsonify({"success": False, "error": str(e)[:300]}), 500


def _app_ctx() -> dict:
    try:
        cfg = get_config() or {}
        lm = (cfg.get("existing_setting") or {}).get("medallion_layer_mapping") or {}
        fmt = lambda l: ".".join(x for x in ((lm.get(l) or {}).get("catalog"), (lm.get(l) or {}).get("schema")) if x)
        return {"metadata": ".".join(x for x in (cfg.get("metadata_catalog"), cfg.get("metadata_schema")) if x),
                "landing": fmt("landing"), "bronze": fmt("bronze"), "silver": fmt("silver"),
                "source_type": (cfg.get("source") or {}).get("source_type", "")}
    except Exception:
        return {}


@healer_bp.route("/healer/ai-models", methods=["GET"])
@login_required
def healer_ai_models():
    try:
        import model_gateway
        return jsonify({"success": True, "models": model_gateway.chat_models()})
    except Exception as e:
        return jsonify({"success": False, "error": str(e)[:200], "models": []})


@healer_bp.route("/healer/runs/<int:run_id>/ai-diagnosis", methods=["POST"])
@login_required
def healer_run_ai_diagnosis(run_id):
    """Model-written root-cause analysis from the run's real evidence (errors, traces, params, history)."""
    import model_gateway
    d = request.get_json(silent=True) or {}
    try:
        diag = _jd_client().diagnose(run_id)
    except Exception as e:
        return jsonify({"success": False, "error": str(e)[:300]}), 500
    models = model_gateway.chat_models()
    model = (d.get("model") or "").strip() or (models[0]["name"] if models else "databricks-claude-opus-5")
    question = (d.get("question") or "").strip()[:1000]
    user = jd.ai_context(diag, _app_ctx())
    if question:
        user += "\n\nFollow-up question from the engineer: " + question
    payload = {"messages": [{"role": "system", "content": jd.AI_SYSTEM}, {"role": "user", "content": user}],
               "max_tokens": 1800, "temperature": 0.1}
    try:
        out = model_gateway.invoke(model, payload, feature="job_diagnosis", timeout=120)
    except ValueError as e:
        return jsonify({"success": False, "error": str(e)[:300]}), 400
    except model_gateway.ModelError as e:
        return jsonify({"success": False, "error": str(e)[:400]}), (429 if e.status == 429 else 502)
    try:
        healer._log_event("DIAGNOSIS", healer.Severity.INFO, f"AI analysis for run {run_id} ({out['endpoint']})",
                          details={"run_id": run_id, "model": out["endpoint"]})
    except Exception:
        pass
    return jsonify({"success": True, "analysis": out["text"], "model": out["endpoint"],
                    "model_display": model_gateway.display_name(out["endpoint"]), "note": out.get("note", ""),
                    "usage": out.get("usage", {})})


# ── Failure Forecast (predictive failure detection) ─────────────────────────
_FC_CACHE: dict = {}


def _forecast(days: int, migration_only: bool, tz: int, fresh: bool = False, rng: tuple | None = None):
    """rng = (start_ms, end_ms) for a custom learning window (browser-local day bounds)."""
    import failure_forecast as ff
    key = (days, migration_only, tz, rng)
    hit = _FC_CACHE.get(key)
    if hit and not fresh and time.time() - hit[0] < 60:
        return hit[1]
    c = _jd_client()
    if rng:
        raw = c.list_runs(days=0, limit=1000, start_ms=rng[0], end_ms=rng[1])
    else:
        raw = c.list_runs(days=days, limit=500)
    runs = [jd.slim_run(r, c.host) for r in raw]
    if migration_only:
        runs = [r for r in runs if r["migration"]]
    # A window that ended in the past is scored as of its end (recency weights), not as of today.
    now_ms = min(rng[1], int(time.time() * 1000)) if rng else None
    fc = ff.forecast(runs, tz, now_ms) if now_ms else ff.forecast(runs, tz)
    fc["days"], fc["migration_only"] = days, migration_only
    if rng:
        fc["days"] = max(1, round((rng[1] - rng[0]) / 86_400_000))
        fc["range"] = {"start_ms": rng[0], "end_ms": rng[1]}
    _FC_CACHE.clear()
    _FC_CACHE[key] = (time.time(), fc)
    return fc


def _fc_args(src):
    days = max(3, min(int(src.get("days") or 30), 60))
    tz = max(-840, min(int(src.get("tz") or 0), 840))
    mig = str(src.get("migration_only", "1")).lower() in ("1", "true")
    return days, mig, tz


def _fc_range(src):
    """Custom learning window (start_ms, end_ms) or None. Raises ValueError when invalid."""
    a, b = int(src.get("start_ms") or 0), int(src.get("end_ms") or 0)
    if not a and not b:
        return None
    if not a or not b:
        raise ValueError("Pick both a start and an end date.")
    if b < a:
        raise ValueError("The end date is before the start date.")
    if b - a < 86_400_000 - 1000:
        raise ValueError("Pick a range of at least one day.")
    return a, b


@healer_bp.route("/healer/forecast", methods=["GET"])
@login_required
def healer_forecast():
    """Statistical failure forecast: ?days=30&migration_only=1&tz=<minutes east of UTC>&fresh=1"""
    try:
        days, mig, tz = _fc_args(request.args)
        rng = _fc_range(request.args)
    except ValueError as e:
        msg = str(e) if "date" in str(e) or "range" in str(e) else "invalid days/tz/range"
        return jsonify({"success": False, "error": msg}), 400
    try:
        return jsonify({"success": True, **_forecast(days, mig, tz, request.args.get("fresh") == "1", rng)})
    except Exception as e:
        return jsonify({"success": False, "error": str(e)[:300]}), 500


def _diag_brief(d: dict) -> dict:
    rc = d.get("root_cause") or {}
    failed = [t for t in d.get("tasks") or [] if t.get("status") == "failed"]
    t0 = failed[0] if failed else {}
    return {"run_id": (d.get("run") or {}).get("run_id"), "category": rc.get("category"),
            "title": rc.get("title"), "summary": (rc.get("summary") or rc.get("explanation") or "")[:400],
            "failed_task": t0.get("task_key"), "error": str(t0.get("error") or t0.get("state_message") or "")[:600],
            "hints": d.get("hints") or [], "verdict": (d.get("pattern") or {}).get("verdict")}


@healer_bp.route("/healer/forecast/ai-agent", methods=["POST"])
@login_required
def healer_forecast_agent():
    """AI agent: plans which at-risk jobs to inspect, pulls their latest failure evidence, writes the brief."""
    import failure_forecast as ff
    import model_gateway
    body = request.get_json(silent=True) or {}
    try:
        days, mig, tz = _fc_args(body)
        fc = _forecast(days, mig, tz, rng=_fc_range(body))
    except ValueError as e:
        msg = str(e) if "date" in str(e) or "range" in str(e) else "invalid days/tz/range"
        return jsonify({"success": False, "error": msg}), 400
    except Exception as e:
        return jsonify({"success": False, "error": str(e)[:300]}), 500
    if not fc["jobs"]:
        return jsonify({"success": False, "error": "No job runs in this window to forecast from."}), 400
    models = model_gateway.chat_models()
    model = (body.get("model") or "").strip() or (models[0]["name"] if models else "databricks-claude-opus-5")
    ctx = ff.agent_context(fc)
    steps, usage_total, note, used = [], 0, "", model
    try:
        plan = model_gateway.invoke(model, {"messages": [{"role": "system", "content": ff.AGENT_PLAN},
                                                         {"role": "user", "content": ctx}],
                                            "max_tokens": 300, "temperature": 0}, feature="failure_forecast",
                                    timeout=90)
        used, note = plan["endpoint"], plan.get("note", "")
        usage_total += (plan.get("usage") or {}).get("total_tokens", 0) or 0
        picked = ff.parse_plan(plan["text"], fc["jobs"])
        steps.append({"step": "plan", "text": f"Chose {len(picked)} job(s) to investigate"})
    except ValueError as e:
        return jsonify({"success": False, "error": str(e)[:300]}), 400
    except model_gateway.ModelError as e:
        return jsonify({"success": False, "error": str(e)[:400]}), (429 if e.status == 429 else 502)
    evidence = []
    by = {j["job"]: j for j in fc["jobs"]}
    c = None
    for name in picked:
        rid = by[name]["last_failed_run_id"]
        try:
            c = c or _jd_client()
            evidence.append({"job": name, **_diag_brief(c.diagnose(rid))})
            steps.append({"step": "investigate", "job": by[name]["name"], "run_id": rid,
                          "text": f"Inspected run {rid}: {evidence[-1].get('title') or 'failure'}"})
        except Exception as e:
            steps.append({"step": "investigate", "job": by[name]["name"], "run_id": rid,
                          "text": f"Could not inspect run {rid} ({str(e)[:80]})"})
    try:
        out = model_gateway.invoke(used, {"messages": [
            {"role": "system", "content": ff.AGENT_BRIEF},
            {"role": "user", "content": "FORECAST:\n" + ctx + "\n\nEVIDENCE FROM LATEST FAILURES:\n"
             + json.dumps(evidence, default=str)[:12000]
             + (f"\n\nEngineer's question: {str(body.get('question'))[:800]}" if body.get("question") else "")}],
            "max_tokens": 1800, "temperature": 0.1}, feature="failure_forecast", timeout=120)
    except model_gateway.ModelError as e:
        return jsonify({"success": False, "error": str(e)[:400], "steps": steps}), (429 if e.status == 429 else 502)
    usage_total += (out.get("usage") or {}).get("total_tokens", 0) or 0
    note = note or out.get("note", "")
    steps.append({"step": "brief", "text": "Wrote the predictive brief"})
    try:
        healer._log_event("DIAGNOSIS", healer.Severity.INFO,
                          f"Failure Forecast agent: {fc['summary']['high']} high-risk job(s) ({out['endpoint']})",
                          details={"model": out["endpoint"], "investigated": picked})
    except Exception:
        pass
    return jsonify({"success": True, "brief": out["text"], "steps": steps, "model": out["endpoint"],
                    "model_display": model_gateway.display_name(out["endpoint"]), "note": note,
                    "tokens": usage_total, "summary": fc["summary"]})
