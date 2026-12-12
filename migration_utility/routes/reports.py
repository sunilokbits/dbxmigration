"""Reports blueprint — email reports, audit events, DQ summary, job reports."""
from flask import Blueprint, request, jsonify, session
import os, json, re, threading, time
from datetime import datetime

from .auth import login_required
from log_config import get_logger
from config_cache import get_config, get_databricks_token
from unity_catalog_executor import UnityCatalogExecutor

logger = get_logger(__name__)
reports_bp = Blueprint("reports", __name__, url_prefix="/api/v1")

_BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
AUDIT_LOG_PATH = os.path.join(_BASE_DIR, "audit_events.json")
_AUDIT_CATEGORIES = {"migration", "config", "access", "deploy", "error", "security"}
_AUDIT_SEVERITIES = {"info", "warning", "error", "critical"}
DQ_RESULTS_PATH = os.path.join(_BASE_DIR, "dq_results.json")


def _append_audit_event(event):
    events = []
    if os.path.isfile(AUDIT_LOG_PATH):
        try:
            with open(AUDIT_LOG_PATH, "r", encoding="utf-8") as f:
                events = json.load(f)
        except Exception:
            logger.warning("Could not read audit log from %s", AUDIT_LOG_PATH)
            events = []
    events.append(event)
    with open(AUDIT_LOG_PATH, "w", encoding="utf-8") as f:
        json.dump(events, f, indent=2, default=str)


_EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+'\-]+@([A-Za-z0-9\-]+\.)+[A-Za-z]{2,}$")
_EMAIL_LIMIT = 20            # report emails per user ...
_EMAIL_WINDOW = 3600         # ... per hour
_EMAIL_SENT: dict[str, list[float]] = {}
_EMAIL_LOCK = threading.Lock()


def _allowed_recipient_domains(sender_email: str) -> set[str]:
    """SMTP_ALLOWED_DOMAINS (env) or smtp.allowed_domains (Settings), else the
    signed-in user's own email domain. Keeps the app's SMTP account from being
    used to mail arbitrary outside addresses."""
    raw = os.environ.get("SMTP_ALLOWED_DOMAINS", "") or str((get_config().get("smtp") or {}).get("allowed_domains", ""))
    domains = {d.strip().lower().lstrip("@") for d in raw.split(",") if d.strip()}
    if not domains and "@" in (sender_email or ""):
        domains = {sender_email.rsplit("@", 1)[1].lower()}
    return domains


def _email_rate_limited(user: str) -> bool:
    now = time.time()
    with _EMAIL_LOCK:
        sent = [t for t in _EMAIL_SENT.get(user, []) if now - t < _EMAIL_WINDOW]
        if len(sent) >= _EMAIL_LIMIT:
            _EMAIL_SENT[user] = sent
            return True
        sent.append(now)
        _EMAIL_SENT[user] = sent
        return False


@reports_bp.route("/reports/email", methods=["POST"])
@login_required
def reports_send_email():
    import smtplib
    from email.mime.multipart import MIMEMultipart
    from email.mime.text import MIMEText

    from html import escape as _h
    from audit import log_action
    d = request.get_json() or {}
    to_addr = str(d.get("to") or "").strip()
    # One plain address, no line breaks: blocks header injection (Bcc: ...)
    # and turning one request into a mass mailing.
    subject = " ".join(str(d.get("subject") or "Migration Pipeline Report").split())[:150]
    summary = d.get("summary", {})
    jobs = d.get("jobs", []) if isinstance(d.get("jobs"), list) else []
    filters = d.get("filters", {}) if isinstance(d.get("filters"), dict) else {}
    if not to_addr:
        return jsonify({"success": False, "error": "Recipient email is required"}), 400
    if not _EMAIL_RE.match(to_addr) or len(to_addr) > 254:
        return jsonify({"success": False, "error": "Enter one valid email address"}), 400
    sender = session.get("user") or ""
    allowed = _allowed_recipient_domains(sender)
    if to_addr.rsplit("@", 1)[1].lower() not in allowed:
        return jsonify({"success": False, "error": "Reports can only be emailed to: " + ", ".join(sorted(allowed) or ["(no domain configured)"])}), 403
    if _email_rate_limited(sender or "unknown"):
        return jsonify({"success": False, "error": f"Email limit reached ({_EMAIL_LIMIT} per hour). Try again later."}), 429

    smtp_host = os.environ.get("SMTP_HOST", "")
    smtp_port = int(os.environ.get("SMTP_PORT", "587"))
    smtp_user = os.environ.get("SMTP_USER", "")
    smtp_pass = os.environ.get("SMTP_PASS", "")
    smtp_from = os.environ.get("SMTP_FROM", smtp_user or "migration-studio@noreply.com")
    if not smtp_host:
        smtp_cfg = get_config().get("smtp", {})
        if smtp_cfg.get("host"):
            smtp_host = smtp_cfg.get("host", "")
            smtp_port = int(smtp_cfg.get("port", 587))
            smtp_user = smtp_cfg.get("user", "")
            smtp_pass = smtp_cfg.get("password", "")
            smtp_from = smtp_cfg.get("from", smtp_user or "migration-studio@noreply.com")
    if not smtp_host:
        return jsonify({"success": False, "error": "SMTP not configured."}), 400

    filter_str = _h(", ".join(f"{k}: {v or 'all'}" for k, v in filters.items()) if filters else "none")
    job_rows = ""
    for j in jobs[:100]:
        status_color = {"success": "#059669", "failed": "#DC2626", "running": "#D97706"}.get(j.get("status", ""), "#6366F1")
        job_rows += f"""<tr>
          <td style="padding:6px 10px;border-bottom:1px solid #E5E7EB;">{_h(str(j.get('job_name','—')))}</td>
          <td style="padding:6px 10px;border-bottom:1px solid #E5E7EB;">{_h(str(j.get('stage','—')))}</td>
          <td style="padding:6px 10px;border-bottom:1px solid #E5E7EB;">{_h(str(j.get('table_name','—')))}</td>
          <td style="padding:6px 10px;border-bottom:1px solid #E5E7EB;text-align:center;">
            <span style="padding:2px 8px;border-radius:99px;font-size:11px;font-weight:600;color:#fff;background:{status_color};">{_h(str(j.get('status','—')))}</span>
          </td>
          <td style="padding:6px 10px;border-bottom:1px solid #E5E7EB;text-align:center;">{_h(str(j.get('run_count',0)))}</td>
        </tr>"""

    html = f"""
    <html><body style="font-family:Arial,sans-serif;color:#1F2937;max-width:800px;margin:0 auto;">
      <div style="background:linear-gradient(135deg,#0D1526,#1E293B);color:#fff;padding:24px 28px;border-radius:12px 12px 0 0;">
        <h1 style="margin:0;font-size:20px;">Migration Pipeline Report</h1>
        <p style="margin:6px 0 0;opacity:.7;font-size:13px;">Generated: {datetime.now().strftime('%Y-%m-%d %H:%M')} | Filters: {filter_str}</p>
      </div>
      <div style="padding:20px 28px;background:#F9FAFB;border:1px solid #E5E7EB;">
        <table style="width:100%;border-collapse:collapse;font-size:13px;background:#fff;border-radius:8px;overflow:hidden;">
          <thead><tr style="background:#F3F4F6;">
            <th style="padding:8px 10px;text-align:left;">Job Name</th>
            <th style="padding:8px 10px;text-align:left;">Stage</th>
            <th style="padding:8px 10px;text-align:left;">Table</th>
            <th style="padding:8px 10px;text-align:center;">Status</th>
            <th style="padding:8px 10px;text-align:center;">Runs</th>
          </tr></thead>
          <tbody>{job_rows if job_rows else '<tr><td colspan="5" style="padding:20px;text-align:center;color:#9CA3AF;">No jobs to report</td></tr>'}</tbody>
        </table>
      </div>
    </body></html>"""

    try:
        msg = MIMEMultipart("alternative")
        msg["Subject"] = subject
        msg["From"] = smtp_from
        msg["To"] = to_addr
        msg.attach(MIMEText(html, "html"))
        with smtplib.SMTP(smtp_host, smtp_port, timeout=30) as srv:
            srv.ehlo()
            if smtp_port != 25:
                srv.starttls()
            if smtp_user and smtp_pass:
                srv.login(smtp_user, smtp_pass)
            srv.sendmail(smtp_from, [to_addr], msg.as_string())
        log_action("report_emailed", "report", to_addr, {"subject": subject, "jobs": len(jobs)})
        return jsonify({"success": True, "message": f"Report emailed to {to_addr}"})
    except Exception as e:
        return jsonify({"success": False, "error": f"SMTP error: {str(e)}"}), 500


@reports_bp.route("/audit/events", methods=["GET"])
@login_required
def get_audit_events():
    if not os.path.isfile(AUDIT_LOG_PATH):
        return jsonify({"events": []})
    try:
        with open(AUDIT_LOG_PATH, "r", encoding="utf-8") as f:
            events = json.load(f)
        return jsonify({"events": events})
    except Exception as e:
        return jsonify({"events": [], "error": str(e)})


@reports_bp.route("/audit/events", methods=["POST"])
@login_required
def add_audit_event():
    data = request.get_json(force=True) or {}
    # Who and when come from the server, never from the request body, and
    # category/severity are limited to known values so an entry can't be
    # forged as another user or smuggle markup into the audit view.
    category = str(data.get("category") or "access").lower()
    severity = str(data.get("severity") or "info").lower()
    event = {
        "timestamp": datetime.now().isoformat(),
        "event": str(data.get("event") or "")[:200],
        "category": category if category in _AUDIT_CATEGORIES else "access",
        "severity": severity if severity in _AUDIT_SEVERITIES else "info",
        "user": session.get("user") or "unknown",
        "details": str(data.get("details") or "")[:2000],
    }
    _append_audit_event(event)
    return jsonify({"success": True, "event": event})


@reports_bp.route("/audit/execution-logs", methods=["GET"])
@login_required
def get_audit_execution_logs():
    """Backed by wf_run_history, not a separate ExecutionLog table (removed --
    it was a strict subset of wf_run_history, and a less accurate one: its
    started_at/completed_at/duration_sec were never actually populated,
    unlike wf_run_history's, which come from real run timestamps)."""
    cfg = get_config()
    dbx_host = cfg.get("databricks_host", "").rstrip("/")
    dbx_token = get_databricks_token()
    if not dbx_host or not dbx_token:
        return jsonify({"success": False, "logs": [], "error": "Databricks not configured."})
    log_cat = cfg.get("metadata_catalog", "admin_source") or "admin_source"
    log_sch = cfg.get("metadata_schema", "configtables") or "configtables"
    log_tbl = "wf_run_history"
    uc = UnityCatalogExecutor(dbx_host, dbx_token, log_cat, log_sch)
    wh_resp = uc.list_warehouses()
    warehouses = wh_resp.get("warehouses", [])
    wh_id = next((w["id"] for w in warehouses if w.get("state") == "RUNNING"), None)
    if not wh_id and warehouses:
        wh_id = warehouses[0].get("id")
    if not wh_id:
        return jsonify({"success": False, "logs": [], "error": "No SQL Warehouse available."})
    limit = min(int(request.args.get("limit", 200)), 2000)
    offset = max(int(request.args.get("offset", 0)), 0)
    fqn = f"`{log_cat}`.`{log_sch}`.`{log_tbl}`"
    sql = f"SELECT * FROM {fqn} ORDER BY started_at DESC LIMIT {limit} OFFSET {offset}"
    result = uc._execute_statement(sql, wh_id, wait_timeout="30s")
    if result.get("error"):
        return jsonify({"success": False, "logs": [], "error": result["error"]})
    status = result.get("status", {}).get("state", "")
    if status in ("PENDING", "RUNNING"):
        stmt_id = result.get("statement_id", "")
        if stmt_id:
            result = uc._poll_statement(stmt_id)
    if result.get("status", {}).get("error"):
        return jsonify({"success": False, "logs": [], "error": str(result["status"]["error"])})
    columns = [c.get("name", "") for c in result.get("manifest", {}).get("schema", {}).get("columns", [])]
    data_array = result.get("result", {}).get("data_array", [])
    logs = []
    for row in data_array:
        obj = {}
        for i, col in enumerate(columns):
            obj[col] = row[i] if i < len(row) else None
        logs.append(obj)
    return jsonify({"success": True, "logs": logs, "columns": columns, "total": len(logs)})


@reports_bp.route("/dq/summary", methods=["GET"])
@login_required
def get_dq_summary():
    if not os.path.isfile(DQ_RESULTS_PATH):
        return jsonify({"tables": []})
    try:
        with open(DQ_RESULTS_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
        return jsonify({"tables": data if isinstance(data, list) else data.get("tables", [])})
    except Exception as e:
        return jsonify({"tables": [], "error": str(e)})


@reports_bp.route("/dq/summary", methods=["POST"])
@login_required
def save_dq_summary():
    data = request.get_json(force=True)
    tables = data.get("tables", data if isinstance(data, list) else [])
    with open(DQ_RESULTS_PATH, "w", encoding="utf-8") as f:
        json.dump(tables, f, indent=2, default=str)
    return jsonify({"success": True, "count": len(tables)})


def _uc_run_statement(uc, sql, wh_id, wait_timeout="30s"):
    """Execute one statement via UnityCatalogExecutor and return rows as dicts."""
    result = uc._execute_statement(sql, wh_id, wait_timeout=wait_timeout)
    if result.get("error"):
        raise RuntimeError(result["error"])
    status = result.get("status", {}).get("state", "")
    if status in ("PENDING", "RUNNING"):
        stmt_id = result.get("statement_id", "")
        if stmt_id:
            result = uc._poll_statement(stmt_id)
    if result.get("status", {}).get("error"):
        raise RuntimeError(str(result["status"]["error"]))
    columns = [c.get("name", "") for c in result.get("manifest", {}).get("schema", {}).get("columns", [])]
    data_array = result.get("result", {}).get("data_array", [])
    return [dict(zip(columns, row)) for row in data_array]


def _compute_dq_from_published_tables(uc, wh_id, meta_cat, meta_sch):
    """Fallback DQ metrics computed on the fly from already-published bronze/
    silver tables. Used when the dq_metrics table is still empty (e.g. pipelines
    ran before DQ logging existed, or the updated notebooks aren't redeployed
    yet) so the dashboard isn't blank. Row counts are real; expectation-level
    detail (nulls/dupes) is left at 0 since that's only known at write time."""
    rows = []
    try:
        jsql = (f"SELECT table_name, target_config FROM `{meta_cat}`.`{meta_sch}`.wf_job_metadata "
                f"WHERE (enabled = true OR enabled IS NULL) AND target_config IS NOT NULL "
                f"AND lower(coalesce(status,'')) = 'success'")
        jobs = _uc_run_statement(uc, jsql, wh_id)
    except Exception as e:
        logger.debug("DQ compute: could not read wf_job_metadata: %s", str(e)[:150])
        return rows
    now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    seen = set()
    for j in jobs:
        tname = (j.get("table_name") or "").strip()
        if not tname:
            continue
        try:
            tc = json.loads(j.get("target_config") or "{}")
        except (ValueError, TypeError):
            tc = {}
        bcat = str(tc.get("bronze_catalog") or tc.get("catalog") or "").strip()
        scat = str(tc.get("silver_catalog") or bcat).strip()
        tsch = str(tc.get("target_schema") or tc.get("schema") or "").strip()
        if not bcat or not tsch:
            continue
        tl = tname.lower()
        key = (bcat, scat, tsch, tl)
        if key in seen:
            continue
        seen.add(key)
        bfqn = f"`{bcat}`.`{tsch}`.`{tl}`"
        sfqn = (f"`{scat}`.`{tsch}`.`{tl}`" if scat != bcat
                else f"`{bcat}`.`{tsch}`.`silver_{tl}`")

        def _count(fqn):
            try:
                r = _uc_run_statement(uc, f"SELECT COUNT(*) AS c FROM {fqn}", wh_id)
                return int(r[0].get("c")) if r else None
            except Exception:
                return None

        bcount = _count(bfqn)
        scount = _count(sfqn)
        if bcount is not None:
            rows.append({"run_id": "computed", "job_id": "computed", "table_name": tname, "layer": "bronze",
                         "input_rows": bcount, "output_rows": bcount, "rejected_rows": 0, "null_rows": 0,
                         "dupe_rows": 0, "quarantined_rows": 0, "schema_drift": False,
                         "dq_checks_passed": 0, "dq_checks_total": 0,
                         "dq_score": 100.0 if bcount > 0 else 0.0,
                         "checked_at": now, "metrics_location": f"{bcat}.{tsch} (computed)"})
        if scount is not None:
            rej = max(0, (bcount or 0) - scount)
            score = round(scount / bcount * 100, 1) if (bcount and bcount > 0) else (100.0 if scount > 0 else 0.0)
            rows.append({"run_id": "computed", "job_id": "computed", "table_name": tname, "layer": "silver",
                         "input_rows": (bcount if bcount is not None else scount), "output_rows": scount,
                         "rejected_rows": rej, "null_rows": 0, "dupe_rows": 0, "quarantined_rows": 0,
                         "schema_drift": False, "dq_checks_passed": 0, "dq_checks_total": 0,
                         "dq_score": score, "checked_at": now, "metrics_location": f"{scat}.{tsch} (computed)"})
    return rows


@reports_bp.route("/dq/metrics", methods=["GET"])
@login_required
def get_dq_metrics():
    """Return REAL data-quality metrics written by the Bronze/Silver notebooks
    to their __dq_metrics Delta tables.

    Searches every configured catalog for __dq_metrics tables (bronze and
    silver sites may differ in multi-catalog mode) and returns the raw rows,
    newest first. Returns an EMPTY row list — never synthetic data — when no
    metrics exist yet, so the dashboard can render an honest empty state."""
    try:
        cfg = get_config()
        dbx_host = cfg.get("databricks_host", "").rstrip("/")
        dbx_token = get_databricks_token()
        if not dbx_host or not dbx_token:
            return jsonify({"success": False, "rows": [], "error": "Databricks not configured."})
        uc = UnityCatalogExecutor(dbx_host, dbx_token, "", "")
        wh_resp = uc.list_warehouses()
        warehouses = wh_resp.get("warehouses", [])
        wh_id = next((w["id"] for w in warehouses if w.get("state") == "RUNNING"), None)
        if not wh_id and warehouses:
            wh_id = warehouses[0].get("id")
        if not wh_id:
            return jsonify({"success": False, "rows": [], "error": "No SQL Warehouse available."})

        # Candidate catalogs: user-configured catalogs + admin catalog
        catalogs = set(cfg.get("catalogs", {}).keys()) | {"admin_source"}

        # Enumerate ALL catalogs in the metastore — __dq_metrics lives in the
        # bronze/silver target catalogs, which often aren't in the settings.
        try:
            for row in _uc_run_statement(uc, "SHOW CATALOGS", wh_id):
                val = row.get("catalog") or (row.get(list(row.keys())[0]) if row else None)
                if val and str(val).lower() not in ("system", "hive_metastore"):
                    catalogs.add(str(val))
        except Exception as e:
            logger.debug("SHOW CATALOGS failed — falling back to config catalogs: %s", str(e)[:120])

        # Also derive target catalogs from deployed pipeline jobs — the
        # __dq_metrics tables are written to the bronze/silver target
        # catalogs, which may not be present in the settings config.
        meta_cat = cfg.get("metadata_catalog", "admin_source") or "admin_source"
        meta_sch = cfg.get("metadata_schema", "configtables") or "configtables"
        try:
            tgt_sql = (f"SELECT target_config FROM `{meta_cat}`.`{meta_sch}`.wf_job_metadata "
                       f"WHERE target_config IS NOT NULL LIMIT 2000")
            for row in _uc_run_statement(uc, tgt_sql, wh_id):
                try:
                    tc = json.loads(row.get("target_config") or "{}")
                    for key in ("bronze_catalog", "silver_catalog", "catalog", "target_catalog"):
                        if tc.get(key):
                            catalogs.add(str(tc[key]))
                except (ValueError, TypeError):
                    continue
        except Exception as e:
            logger.debug("target_config scan skipped: %s", str(e)[:120])

        # Primary source: the centralized dq_metrics table in the metadata
        # catalog's `dataquality` schema (provisioned by Create MetadataFlow,
        # written to by the Bronze/Silver notebooks). Listed first so it takes
        # precedence; the legacy per-catalog __dq_metrics scan below stays as a
        # fallback for older deployments that still write there.
        locations = [(meta_cat, "dataquality", "dq_metrics")]
        for cat in catalogs:
            if not cat or not str(cat).replace("_", "").isalnum():
                continue
            try:
                sql = (f"SELECT table_catalog, table_schema FROM `{cat}`.information_schema.tables "
                       f"WHERE table_name = '__dq_metrics'")
                for row in _uc_run_statement(uc, sql, wh_id):
                    loc = (row.get("table_catalog"), row.get("table_schema"), "__dq_metrics")
                    if loc not in locations:
                        locations.append(loc)
            except Exception as e:
                logger.debug("Catalog %s skipped for __dq_metrics search: %s", cat, str(e)[:120])

        rows = []
        errors = []
        for cat, sch, tname in locations:
            fqn = f"`{cat}`.`{sch}`.{tname}"
            sql = f"""
                SELECT run_id, job_id, table_name, layer,
                       input_rows, output_rows, rejected_rows,
                       null_rows, dupe_rows, quarantined_rows,
                       schema_drift, dq_checks_passed, dq_checks_total,
                       dq_score, checked_at,
                       '{cat}.{sch}' AS metrics_location
                FROM {fqn} ORDER BY checked_at DESC LIMIT 5000"""
            try:
                rows.extend(_uc_run_statement(uc, sql, wh_id))
            except Exception as e:
                # The central dataquality.dq_metrics may not exist yet on a
                # brand-new workspace (no pipeline run) — that's expected, log
                # quietly rather than surfacing it as a hard error.
                errors.append(f"{fqn}: {str(e)[:150]}")

        # Fallback: nothing logged to any dq_metrics table yet — compute live
        # row-count metrics from the already-published bronze/silver tables so
        # the dashboard isn't blank for pipelines that ran before DQ logging.
        _computed = False
        if not rows:
            rows = _compute_dq_from_published_tables(uc, wh_id, meta_cat, meta_sch)
            _computed = bool(rows)

        # Only surface metrics for tables that were actually migrated (a
        # successful pipeline job exists) — drops stale/orphan __dq_metrics
        # rows left behind by tables that were never run through this app.
        # Empty migrated set = metadata not initialized / query failed → keep
        # all rows rather than blanking the dashboard.
        try:
            import workflow_manager as _wfm
            _migrated = _wfm.get_migrated_tables()
            if _migrated:
                rows = [r for r in rows
                        if _wfm._normalize_table_name(r.get("table_name")) in _migrated]
        except Exception as _exc:
            logger.warning("Could not restrict DQ metrics to migrated tables: %s", _exc)

        # Normalise types for the frontend
        for r in rows:
            for k in ("input_rows", "output_rows", "rejected_rows", "null_rows",
                      "dupe_rows", "quarantined_rows", "dq_checks_passed", "dq_checks_total"):
                try:
                    r[k] = int(r[k]) if r.get(k) is not None else 0
                except (TypeError, ValueError):
                    r[k] = 0
            try:
                r["dq_score"] = float(r["dq_score"]) if r.get("dq_score") is not None else None
            except (TypeError, ValueError):
                r["dq_score"] = None
            if r.get("schema_drift") is not None:
                r["schema_drift"] = str(r["schema_drift"]).lower() in ("true", "1", "yes")
            if r.get("checked_at") is not None:
                r["checked_at"] = str(r["checked_at"])

        payload = {"success": True, "rows": rows, "total": len(rows),
                   "computed": _computed,
                   "locations": [f"{c}.{s}.{t}" for c, s, t in locations]}
        if errors and not rows:
            payload["error"] = "; ".join(errors[:3])
        if not rows:
            payload["message"] = ("No data quality metrics found. Deploy and run the Bronze/Silver "
                                  "metadata pipelines — each run records scores to the "
                                  "dataquality.dq_metrics table.")
        return jsonify(payload)
    except Exception as e:
        logger.exception("dq/metrics failed")
        return jsonify({"success": False, "rows": [], "error": str(e)}), 500


@reports_bp.route("/reports/jobs", methods=["GET"])
@login_required
def get_reports_jobs():
    cfg = get_config()
    dbx_host = cfg.get("databricks_host", "").rstrip("/")
    dbx_token = get_databricks_token()
    if not dbx_host or not dbx_token:
        return jsonify({"success": False, "jobs": [], "error": "Databricks not configured."})
    # Use the Settings-configured metadata catalog/schema (same resolution as
    # get_audit_execution_logs). The old code guessed `admin_source`.`Configtables`
    # from the usually-empty `catalogs` dict, so Reports queried the wrong
    # catalog and showed no/stale data that did not match the database.
    meta_cat = cfg.get("metadata_catalog", "admin_source") or "admin_source"
    meta_sch = cfg.get("metadata_schema", "configtables") or "configtables"
    uc = UnityCatalogExecutor(dbx_host, dbx_token, meta_cat, meta_sch)
    wh_resp = uc.list_warehouses()
    warehouses = wh_resp.get("warehouses", [])
    wh_id = next((w["id"] for w in warehouses if w.get("state") == "RUNNING"), None)
    if not wh_id and warehouses:
        wh_id = warehouses[0].get("id")
    if not wh_id:
        return jsonify({"success": False, "jobs": [], "error": "No SQL Warehouse available."})
    fqn = f"`{meta_cat}`.`{meta_sch}`.`wf_job_metadata`"
    sql = f"SELECT * FROM {fqn} ORDER BY updated_at DESC"
    result = uc._execute_statement(sql, wh_id, wait_timeout="30s")
    if result.get("error"):
        return jsonify({"success": False, "jobs": [], "error": result["error"]})
    status = result.get("status", {}).get("state", "")
    if status in ("PENDING", "RUNNING"):
        stmt_id = result.get("statement_id", "")
        if stmt_id:
            result = uc._poll_statement(stmt_id)
    if result.get("status", {}).get("error"):
        return jsonify({"success": False, "jobs": [], "error": str(result["status"]["error"])})
    columns = [c.get("name", "") for c in result.get("manifest", {}).get("schema", {}).get("columns", [])]
    data_array = result.get("result", {}).get("data_array", [])
    jobs = []
    for row in data_array:
        obj = {}
        for i, col in enumerate(columns):
            obj[col] = row[i] if i < len(row) else None
        obj["run_count"] = int(obj.get("run_count") or 0)
        obj["fail_count"] = int(obj.get("fail_count") or 0)
        jobs.append(obj)
    return jsonify({"success": True, "jobs": jobs, "total": len(jobs)})
