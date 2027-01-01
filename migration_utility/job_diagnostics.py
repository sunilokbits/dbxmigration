"""Job diagnostics for the System Health Check page.

Lists Databricks job runs with status filters, and explains a run: which task
failed, the real error (task output, stack trace, SDP pipeline error events),
a root-cause classification with concrete fix steps, the job's recent run
pattern and which one-click actions apply (repair, cancel, open).

Pure helpers (``classify``, ``summarize_runs``, ``build_diagnosis``) take plain
dicts so they are unit-tested without a workspace; ``Client`` does the REST calls.
"""

from __future__ import annotations

import re
import time

import requests

STATUS_FILTERS = ("all", "failed", "success", "running", "canceled")
MIGRATION_PREFIX = "Migration Studio"


# ── run status ─────────────────────────────────────────────────────────────
def run_status(run: dict) -> str:
    """failed | success | running | canceled | skipped | pending"""
    st = run.get("state") or {}
    lc = (st.get("life_cycle_state") or run.get("life_cycle") or "").upper()
    rs = (st.get("result_state") or run.get("result_state") or "").upper()
    if lc in ("PENDING", "QUEUED", "BLOCKED", "WAITING_FOR_RETRY"):
        return "pending"
    if lc in ("RUNNING", "TERMINATING"):
        return "running"
    if rs == "SUCCESS":
        return "success"
    if rs in ("CANCELED", "CANCELLED"):
        return "canceled"
    if lc == "SKIPPED" or rs in ("EXCLUDED", "UPSTREAM_CANCELED"):
        return "skipped" if rs != "UPSTREAM_CANCELED" else "canceled"
    if rs in ("FAILED", "TIMEDOUT", "MAXIMUM_CONCURRENT_RUNS_REACHED", "UPSTREAM_FAILED", "SUCCESS_WITH_FAILURES") \
            or lc == "INTERNAL_ERROR":
        return "failed"
    return "pending" if not lc else lc.lower()


def _dur_ms(run: dict) -> int:
    s, e = run.get("start_time") or 0, run.get("end_time") or 0
    if run.get("run_duration"):
        return int(run["run_duration"])
    if s and e and e >= s:
        return int(e - s)
    if s and not e:
        return int(time.time() * 1000 - s)
    return 0


def slim_run(r: dict, host: str = "") -> dict:
    st = r.get("state") or {}
    return {
        "run_id": r.get("run_id"), "job_id": r.get("job_id"),
        "run_name": r.get("run_name") or "", "status": run_status(r),
        "life_cycle": st.get("life_cycle_state", ""), "result_state": st.get("result_state", ""),
        "state_message": (st.get("state_message") or "")[:300],
        "start_time": r.get("start_time"), "end_time": r.get("end_time"), "duration_ms": _dur_ms(r),
        "trigger": (r.get("trigger") or "").lower(), "attempt": r.get("attempt_number", 0),
        "url": r.get("run_page_url") or (f"{host}/#job/{r.get('job_id')}/run/{r.get('run_id')}" if host else ""),
        "migration": (r.get("run_name") or "").startswith(MIGRATION_PREFIX),
    }


def summarize_runs(runs: list[dict]) -> dict:
    n = len(runs)
    by = {k: 0 for k in ("success", "failed", "running", "canceled", "pending", "skipped")}
    for r in runs:
        by[r["status"]] = by.get(r["status"], 0) + 1
    done = by["success"] + by["failed"]
    durs = [r["duration_ms"] for r in runs if r["status"] in ("success", "failed") and r["duration_ms"]]
    return {"total": n, **by, "success_rate": round(100 * by["success"] / done, 1) if done else None,
            "avg_duration_ms": int(sum(durs) / len(durs)) if durs else None}


def filter_runs(runs: list[dict], status: str = "all", q: str = "", migration_only: bool = False) -> list[dict]:
    q = (q or "").strip().lower()
    out = []
    for r in runs:
        if status not in ("", "all") and r["status"] != status:
            continue
        if migration_only and not r["migration"]:
            continue
        if q and q not in (r["run_name"] or "").lower() and q not in str(r["run_id"]) and q not in str(r["job_id"]):
            continue
        out.append(r)
    return out


# ── root cause rules ───────────────────────────────────────────────────────
# (regex, category, severity, title, explanation, steps, actions)
RULES = [
    (r"(?i)(login failed for user|password.*(incorrect|invalid|expired)|authentication failed|SQLServerException: Login)",
     "SOURCE_AUTH", "critical", "Source database login failed",
     "The extract task could not sign in to the source database with the stored credentials.",
     ["Check the source user and password in Settings (they may have been rotated or expired).",
      "Confirm the user still has db_datareader on the source database.",
      "For Azure SQL, confirm the login is not locked out and that AAD/SQL auth matches the setting.",
      "Repair the run once the credential is fixed."],
     ["open_settings", "repair"]),
    (r"(?i)(TCP/IP connection to the host .* has failed|Cannot open server|is not allowed to access the server|"
     r"Client with IP address .* is not allowed|firewall)",
     "SOURCE_NETWORK", "critical", "Source database is unreachable (network / firewall)",
     "Databricks compute could not open a network connection to the source database.",
     ["Allow the Databricks serverless / workspace egress IPs in the Azure SQL firewall (or use a private endpoint).",
      "Check the server name and port (1433) in Settings.",
      "Verify the source server is online.",
      "Repair the run after the network rule is in place."],
     ["open_settings", "repair"]),
    (r"(?i)(connection\s*(reset|refused|timed?\s*out|closed)|read timed out|SocketTimeoutException)",
     "CONNECTION", "error", "Connection dropped or timed out",
     "A connection to the source or a service was lost mid-run; usually transient (network blip, source busy).",
     ["Repair the run — transient connection errors normally succeed on retry.",
      "If it repeats, extract in smaller partitions (lower fetch size / more partitions) or run off-peak.",
      "Check source DB DTU/vCore utilisation at the time of failure."],
     ["repair"]),
    (r"(?i)(TABLE_OR_VIEW_NOT_FOUND|table or view .* (not found|cannot be found)|Table .* not found|"
     r"\[?SCHEMA_NOT_FOUND\]?|Invalid object name)",
     "OBJECT_NOT_FOUND", "error", "Table, view or schema not found",
     "The job referenced a table/schema that does not exist where it looked (source object renamed, or target "
     "catalog/schema not created / mis-mapped).",
     ["If it's a source object (Invalid object name): confirm the table still exists and re-run Discovery.",
      "If it's a Databricks object: check the Layer Mapping (catalog.schema) in Settings and that the schema exists.",
      "Re-create the pipeline for this table from Pipeline Studio if its target changed.",
      "Repair the run."],
     ["open_pipeline_studio", "repair"]),
    (r"(?i)(PERMISSION_DENIED|User does not have (USE|SELECT|MODIFY|CREATE)|Insufficient privileges|"
     r"does not have permission|\b403\b)",
     "PERMISSION", "critical", "Permission denied in Unity Catalog / workspace",
     "The identity running the job lacks a privilege on a catalog, schema, table, volume or the job itself.",
     ["Read the object named in the error and grant the missing privilege (e.g. USE CATALOG, USE SCHEMA, "
      "SELECT, MODIFY, READ VOLUME / WRITE VOLUME) to the job's run-as identity.",
      "If the job runs as the app service principal, grant it on the target catalogs.",
      "Repair the run after granting."],
     ["repair"]),
    (r"(?i)(DELTA_CONCURRENT|ConcurrentAppendException|ConcurrentDeleteRead|ConcurrentModification|"
     r"CONCURRENT_UPDATE|MetadataChangedException)",
     "CONCURRENCY", "warning", "Concurrent write conflict on a Delta table",
     "Two writers touched the same Delta table at once (e.g. two runs of the same table, or OPTIMIZE during load).",
     ["Repair the run — conflicts are transient.",
      "Make sure only one run per table is active (the per-table job queues a second run).",
      "Avoid running maintenance (OPTIMIZE/VACUUM) on the table during loads."],
     ["repair"]),
    (r"(?i)(DELTA_SCHEMA_CHANGE|schema mismatch|A schema mismatch detected|DELTA_FAILED_TO_MERGE_FIELDS|"
     r"Cannot (cast|up cast)|incompatible (schema|type)|UNRESOLVED_COLUMN|cannot resolve)",
     "SCHEMA", "error", "Schema mismatch / type change",
     "The source schema changed (new/renamed column or type change) and the target table could not absorb it.",
     ["Compare source vs target in Schema Comparison.",
      "For additive changes enable schema evolution (mergeSchema) or full-refresh the table.",
      "For type changes, full-refresh the Bronze/Silver table (run a full load) so it is rebuilt with the new types.",
      "Repair the run."],
     ["open_schema_comparison", "repair"]),
    (r"(?i)(OutOfMemoryError|out of memory|GC overhead|Java heap space|Container killed .* memory|"
     r"DRIVER_OUT_OF_MEMORY|exceeded memory)",
     "MEMORY", "critical", "Out of memory",
     "The driver or an executor ran out of memory (very wide/large table, skewed partition or collect()).",
     ["Repair the run on serverless (auto-scales) or use a larger cluster/driver.",
      "Extract in more partitions (partition column + numPartitions) so each task holds less data.",
      "Avoid collecting large results to the driver."],
     ["repair"]),
    (r"(?i)(No space left on device|disk space|DiskSpaceException)",
     "DISK", "critical", "Disk full on compute",
     "Local disk on the compute filled up (large shuffle or spill).",
     ["Repair on serverless or a cluster with larger local disks.",
      "Reduce shuffle (more partitions, fewer wide joins)."],
     ["repair"]),
    (r"(?i)(pipeline update .* failed|Update .* is FAILED|DLT|Lakeflow|flow .* failed|"
     r"pipelines\.|STREAMING_TABLE|MATERIALIZED_VIEW|UPDATE_FAILED)",
     "PIPELINE", "error", "SDP (Lakeflow) pipeline update failed",
     "The Bronze/Silver pipeline update failed; the pipeline's own error event has the specific cause (shown below).",
     ["Read the pipeline error events below — they name the failing flow and reason.",
      "Open the pipeline in Databricks to see the flow graph and event log.",
      "If a table is owned by another pipeline, re-create this table's pipeline from Pipeline Studio.",
      "Repair the run (re-runs only the failed tasks)."],
     ["open_pipeline", "repair"]),
    (r"(?i)(Notebook not found|RESOURCE_DOES_NOT_EXIST.*(notebook|path)|Unable to access the notebook)",
     "NOTEBOOK_MISSING", "error", "Notebook not found",
     "A task points to a notebook path that does not exist (notebooks not deployed, or the folder moved).",
     ["Re-deploy the metadata notebooks (Deploy Notebooks, or let CI republish them).",
      "Repair the run."],
     ["open_deploy_notebooks", "repair"]),
    (r"(?i)(MAXIMUM_CONCURRENT_RUNS_REACHED|max concurrent runs)",
     "CONCURRENT_RUNS", "warning", "Skipped: another run of this job was active",
     "The job allows one run at a time and a previous run was still going.",
     ["Wait for the active run to finish, then run again (or enable queueing on the job)."],
     ["open_job"]),
    (r"(?i)(TIMEDOUT|timed out after|timeout_seconds|Run timed out)",
     "TIMEOUT", "warning", "Task timed out",
     "A task exceeded its timeout (large table or slow source).",
     ["Increase the task timeout or extract in more partitions.",
      "Run large tables in a separate batch / off-peak.",
      "Repair the run."],
     ["repair"]),
    (r"(?i)(QUOTA_EXCEEDED|quota|RESOURCE_EXHAUSTED|too many requests|\b429\b|rate limit)",
     "QUOTA", "warning", "Quota / rate limit reached",
     "A workspace or cloud quota (or API rate limit) was hit.",
     ["Retry later or reduce parallel table jobs per batch.",
      "Ask the workspace admin to raise the relevant quota."],
     ["repair"]),
    (r"(?i)(PARSE_SYNTAX_ERROR|ParseException|SyntaxError|NameError|TypeError|KeyError|AttributeError)",
     "CODE", "error", "Code error in a notebook",
     "The notebook raised a code/syntax error — not data related; re-running won't help until the code is fixed.",
     ["Open the failed task output (stack trace below) to see the failing line.",
      "Re-deploy the latest notebooks (they may be out of date), then repair the run."],
     ["open_deploy_notebooks", "repair"]),
    (r"(?i)(recon(ciliation)?.*(fail|mismatch)|count mismatch|row count)",
     "RECONCILIATION", "warning", "Reconciliation check failed",
     "Source and target counts/checksums did not match (data still loading, duplicates, or filters).",
     ["Open the Reconciliation Report for this table.",
      "If Bronze has duplicates from earlier re-runs, run a full load so the table is truncated and reloaded.",
      "Repair only the reconciliation task once the data is fixed."],
     ["open_reconciliation", "repair"]),
]

SEVERITY_ORDER = {"critical": 0, "error": 1, "warning": 2, "info": 3}


def classify(text: str) -> dict:
    """Best matching rule for an error text (first match wins; rules are ordered specific → generic)."""
    t = text or ""
    for rx, cat, sev, title, expl, steps, actions in RULES:
        m = re.search(rx, t)
        if m:
            return {"category": cat, "severity": sev, "title": title, "explanation": expl,
                    "steps": list(steps), "actions": list(actions), "matched": m.group(0)[:120]}
    return {"category": "UNCLASSIFIED", "severity": "error", "title": "Task failed",
            "explanation": "The error did not match a known pattern; the full message and stack trace are below.",
            "steps": ["Read the error and stack trace below.", "Repair the run if the cause looks transient.",
                      "Use Ask Genie with the error text for a deeper explanation."],
            "actions": ["repair"], "matched": ""}


def _first_line(text: str, n: int = 400) -> str:
    for line in (text or "").splitlines():
        line = line.strip()
        if line:
            return line[:n]
    return (text or "")[:n]


_SECRET_RX = re.compile(r"(?i)(pass|pwd|secret|token|credential|key_b64|_b64$)")


def _redact(name: str, value) -> str:
    v = "" if value is None else str(value)
    if _SECRET_RX.search(name or ""):
        return "•••• (hidden)" if v else ""
    return v[:300]


def run_parameters(run: dict) -> dict:
    """Job parameters and each task's resolved notebook parameters (secrets hidden)."""
    jp = {}
    for p in run.get("job_parameters") or []:
        name = p.get("name", "")
        val = p.get("value", p.get("default", ""))
        jp[name] = val
    tasks = {}
    for t in run.get("tasks") or []:
        bp = (t.get("notebook_task") or {}).get("base_parameters") or {}
        if not bp:
            continue
        res = {}
        for k, v in bp.items():
            sv = str(v)
            m = re.fullmatch(r"\{\{\s*job\.parameters\.([\w.-]+)\s*\}\}", sv.strip())
            if m:
                sv = str(jp.get(m.group(1), ""))
            res[k] = _redact(k, sv)
        tasks[t.get("task_key")] = res
    return {"job": {k: _redact(k, v) for k, v in jp.items()}, "tasks": tasks}


def build_diagnosis(run: dict, task_outputs: dict, history: list[dict], pipeline_errors: dict | None = None,
                    host: str = "") -> dict:
    """``run``: jobs/runs/get (with tasks). ``task_outputs``: task run_id -> runs/get-output.
    ``history``: recent runs of the same job (slim). ``pipeline_errors``: pipeline_id -> [messages]."""
    pipeline_errors = pipeline_errors or {}
    base = slim_run(run, host)
    tasks = []
    t0 = min([t.get("start_time") or 0 for t in run.get("tasks") or [] if t.get("start_time")] or [0])
    for t in run.get("tasks") or []:
        st = t.get("state") or {}
        status = run_status(t)
        out = task_outputs.get(t.get("run_id")) or {}
        err = out.get("error") or ""
        trace = out.get("error_trace") or ""
        msg = st.get("state_message") or ""
        pid = (t.get("pipeline_task") or {}).get("pipeline_id")
        perr = pipeline_errors.get(pid) or []
        text = "\n".join(x for x in (err, msg, "\n".join(perr), trace[:4000]) if x)
        item = {
            "task_key": t.get("task_key"), "run_id": t.get("run_id"), "status": status,
            "result_state": st.get("result_state", ""), "start_time": t.get("start_time"),
            "end_time": t.get("end_time"), "duration_ms": _dur_ms(t),
            "offset_ms": (t.get("start_time") - t0) if t.get("start_time") and t0 else 0,
            "depends_on": [d.get("task_key") for d in t.get("depends_on") or []],
            "kind": ("pipeline" if t.get("pipeline_task") else "notebook" if t.get("notebook_task")
                     else "other"),
            "notebook": (t.get("notebook_task") or {}).get("notebook_path", ""),
            "pipeline_id": pid, "error": _first_line(err or msg or (perr[0] if perr else "")),
            "error_full": (err or msg)[:4000], "error_trace": trace[:8000], "pipeline_errors": perr[:10],
            "url": t.get("run_page_url") or "",
        }
        if status == "failed":
            item["diagnosis"] = classify(text)
        tasks.append(item)

    failed = [t for t in tasks if t["status"] == "failed"]
    # Root task: a failed task none of whose dependencies failed (upstream failures cascade).
    failed_keys = {t["task_key"] for t in failed}
    roots = [t for t in failed if not (set(t["depends_on"]) & failed_keys)] or failed
    roots.sort(key=lambda t: SEVERITY_ORDER.get(t["diagnosis"]["severity"], 9))
    primary = roots[0] if roots else None
    if primary:
        d = primary["diagnosis"]
        root = {**d, "task_key": primary["task_key"], "error": primary["error"],
                "summary": f"{primary['task_key']} failed: {d['title']}."}
    elif base["status"] == "failed":
        d = classify(base["state_message"])
        root = {**d, "task_key": "", "error": base["state_message"], "summary": d["title"]}
    else:
        root = None

    # Job history pattern
    hist = [h for h in history if h.get("run_id") != base["run_id"]][:20]
    done = [h for h in hist if h["status"] in ("success", "failed")]
    fails = sum(1 for h in done if h["status"] == "failed")
    streak = 0
    for h in hist:
        if h["status"] == "failed":
            streak += 1
        elif h["status"] == "success":
            break
    last_ok = next((h for h in hist if h["status"] == "success"), None)
    pattern = {
        "runs": len(hist), "failure_rate": round(100 * fails / len(done), 1) if done else None,
        "failed_before_in_row": streak, "last_success": last_ok,
        "verdict": ("first failure after successful runs — likely transient or a recent change"
                    if base["status"] == "failed" and streak == 0 and last_ok else
                    "failing repeatedly — fix the root cause before re-running"
                    if base["status"] == "failed" and streak >= 2 else
                    "flaky — fails intermittently" if done and 0 < fails < len(done) and fails / len(done) >= 0.2 else
                    "healthy history" if done and not fails else ""),
        "recent": [{"run_id": h["run_id"], "status": h["status"], "start_time": h["start_time"],
                    "duration_ms": h["duration_ms"]} for h in hist[:12]],
    }

    actions = []
    if base["status"] == "failed":
        actions.append({"id": "repair", "label": "Repair run (re-run failed tasks)", "primary": True})
    if base["status"] in ("running", "pending"):
        actions.append({"id": "cancel", "label": "Cancel run"})
        actions.append({"id": "monitor", "label": "Monitor with auto-heal"})
    for a in (root or {}).get("actions", []):
        if a != "repair" and a not in [x["id"] for x in actions]:
            actions.append({"id": a, "label": _ACTION_LABELS.get(a, a)})
    actions.append({"id": "open_run", "label": "Open in Databricks", "url": base["url"]})

    params = run_parameters(run)
    hints = []
    for tk, ps in params["tasks"].items():
        empty = [k for k in ("bronze_catalog", "target_schema", "silver_catalog") if k in ps and not ps[k]]
        if empty and any(t["task_key"] == tk and t["status"] == "failed" for t in tasks):
            hints.append(f"Task '{tk}' ran with empty {', '.join(empty)} — it fell back to the metadata "
                         f"catalog. Re-run the table from the app (it rebuilds the job with the Layer Mapping) "
                         f"or set the Layer Mapping in Settings.")
    if root and hints:
        root = dict(root, steps=hints + list(root.get("steps") or []))
    return {"run": base, "tasks": tasks, "root_cause": root, "pattern": pattern, "actions": actions,
            "failed_tasks": len(failed), "cascaded_tasks": len(failed) - len(roots), "parameters": params,
            "hints": hints}


_ACTION_LABELS = {
    "open_settings": "Open Settings", "open_pipeline_studio": "Open Pipeline Studio",
    "open_schema_comparison": "Open Schema Comparison", "open_reconciliation": "Open Reconciliation Report",
    "open_deploy_notebooks": "Open Deploy Notebooks", "open_pipeline": "Open pipeline in Databricks",
    "open_job": "Open job in Databricks",
}


# ── REST client ────────────────────────────────────────────────────────────
class Client:
    def __init__(self, host: str, token: str, timeout: int = 20):
        self.host = (host or "").rstrip("/")
        self.h = {"Authorization": f"Bearer {token}"}
        self.timeout = timeout

    def _get(self, path, params=None):
        r = requests.get(f"{self.host}{path}", headers=self.h, params=params or {}, timeout=self.timeout)
        if r.status_code != 200:
            raise RuntimeError(f"Databricks API {r.status_code}: {r.text[:200]}")
        return r.json()

    def _post(self, path, body):
        r = requests.post(f"{self.host}{path}", headers=self.h, json=body, timeout=self.timeout)
        if r.status_code != 200:
            raise RuntimeError(f"Databricks API {r.status_code}: {r.text[:300]}")
        return r.json() if r.text else {}

    def list_runs(self, days: int = 7, limit: int = 200, job_id=None,
                  start_ms: int | None = None, end_ms: int | None = None) -> list[dict]:
        params = {"limit": 25, "expand_tasks": "false"}
        if start_ms:
            params["start_time_from"] = int(start_ms)
        elif days:
            params["start_time_from"] = int((time.time() - days * 86400) * 1000)
        if end_ms:
            params["start_time_to"] = int(end_ms)
        if job_id:
            params["job_id"] = int(job_id)
        out, token = [], None
        for _ in range(max(1, limit // 25)):
            if token:
                params["page_token"] = token
            d = self._get("/api/2.1/jobs/runs/list", params)
            out += d.get("runs", [])
            token = d.get("next_page_token")
            if not token or not d.get("has_more", True) or len(out) >= limit:
                break
        return out[:limit]

    def get_run(self, run_id):
        return self._get("/api/2.1/jobs/runs/get", {"run_id": int(run_id)})

    def get_output(self, task_run_id):
        try:
            return self._get("/api/2.1/jobs/runs/get-output", {"run_id": int(task_run_id)})
        except Exception as e:
            return {"error": "", "_fetch_error": str(e)[:200]}

    def pipeline_errors(self, pipeline_id, since_ms=None) -> list[str]:
        try:
            d = self._get(f"/api/2.0/pipelines/{pipeline_id}/events",
                          {"max_results": 100, "order_by": "timestamp desc"})
        except Exception:
            return []
        msgs = []
        for e in d.get("events", []):
            if (e.get("level") or "").upper() not in ("ERROR",):
                continue
            ex = (e.get("error") or {}).get("exceptions") or []
            detail = "; ".join(f"{x.get('class_name', '')}: {x.get('message', '')}".strip(": ") for x in ex[:2])
            msg = (e.get("message") or "") + (f" — {detail}" if detail else "")
            if msg and msg not in msgs:
                msgs.append(msg[:1500])
        return msgs[:10]

    def repair(self, run_id):
        return self._post("/api/2.1/jobs/runs/repair", {"run_id": int(run_id), "rerun_all_failed_tasks": True})

    def cancel(self, run_id):
        return self._post("/api/2.1/jobs/runs/cancel", {"run_id": int(run_id)})

    def diagnose(self, run_id) -> dict:
        run = self.get_run(run_id)
        outs, perrs = {}, {}
        for t in run.get("tasks") or []:
            if run_status(t) != "failed":
                continue
            if t.get("notebook_task") or t.get("spark_python_task") or t.get("python_wheel_task"):
                outs[t.get("run_id")] = self.get_output(t.get("run_id"))
            pid = (t.get("pipeline_task") or {}).get("pipeline_id")
            if pid and pid not in perrs:
                perrs[pid] = self.pipeline_errors(pid)
        history = []
        if run.get("job_id"):
            try:
                history = [slim_run(r, self.host) for r in self.list_runs(days=60, limit=25, job_id=run["job_id"])]
            except Exception:
                history = []
        return build_diagnosis(run, outs, history, perrs, self.host)


# ── AI root-cause analysis prompt ──────────────────────────────────────────
AI_SYSTEM = (
    "You are a senior Databricks platform engineer and SRE diagnosing a failed job run of a SQL Server/"
    "Azure SQL → Databricks migration app (Migration Studio). Each table has a job: extract (JDBC to a UC "
    "Volume landing folder) → bronze_silver (Lakeflow SDP pipeline: Auto Loader streaming Bronze table + "
    "Silver materialized view) or bronze → silver notebooks → dq_metrics, reconciliation (source vs Bronze "
    "counts/checksums), cleanup. Answer ONLY from the evidence given; say what is uncertain. Be concise and "
    "specific: name the exact table/catalog/schema/parameter/setting involved.\n"
    "Reply in Markdown with exactly these sections:\n"
    "### Root cause\n(1–3 sentences)\n### Evidence\n(bullets quoting the decisive error lines/parameters)\n"
    "### Fix now\n(numbered, concrete steps; include exact SQL/GRANT/config values where relevant; say "
    "whether 'Repair run' is enough)\n### Prevent it\n(1–3 bullets)\n### Confidence\n(High/Medium/Low + why)"
)


def ai_context(d: dict, app_ctx: dict | None = None) -> str:
    """Compact, secret-free evidence for the model (≈ under 6k tokens)."""
    r, rc, p = d.get("run") or {}, d.get("root_cause") or {}, d.get("pattern") or {}
    lines = [f"Run: {r.get('run_name')} (run_id {r.get('run_id')}, job_id {r.get('job_id')}) status={r.get('status')} "
             f"result={r.get('result_state')} duration_ms={r.get('duration_ms')} trigger={r.get('trigger')}",
             f"Run state message: {r.get('state_message') or '-'}"]
    if rc:
        lines.append(f"Rule-based classification: {rc.get('category')} / {rc.get('title')} (severity {rc.get('severity')})")
    lines.append("Tasks (key, status, duration_ms, depends_on):")
    for t in d.get("tasks") or []:
        lines.append(f"- {t['task_key']}: {t['status']} {t.get('duration_ms')}ms deps={t.get('depends_on')} "
                     f"kind={t.get('kind')} {t.get('notebook') or ''}")
    for t in d.get("tasks") or []:
        if t["status"] != "failed":
            continue
        lines.append(f"\n## Failed task {t['task_key']}")
        if t.get("error_full"):
            lines.append("Error:\n" + t["error_full"][:2500])
        for m in (t.get("pipeline_errors") or [])[:5]:
            lines.append("Pipeline error event: " + m[:800])
        if t.get("error_trace"):
            lines.append("Stack trace (head):\n" + t["error_trace"][:2500])
    params = d.get("parameters") or {}
    if params.get("tasks"):
        lines.append("\nTask parameters (secrets hidden):")
        for k, v in params["tasks"].items():
            lines.append(f"- {k}: {v}")
    if p:
        lines.append(f"\nJob history: {p.get('verdict') or '-'}; failure rate {p.get('failure_rate')}% over "
                     f"{p.get('runs')} runs; failed {p.get('failed_before_in_row')} times in a row before this run.")
    for h in d.get("hints") or []:
        lines.append("Hint: " + h)
    if app_ctx:
        lines.append("\nApp configuration: " + "; ".join(f"{k}={v}" for k, v in app_ctx.items() if v))
    return "\n".join(lines)[:24000]
