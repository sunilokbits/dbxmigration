"""FinOps — cost of the migration workloads only.

Two modes, chosen automatically:

* ``actual``   — ``system.billing.usage`` x ``system.billing.list_prices``,
  filtered to this app's workloads: serverless jobs whose name starts with
  "Migration Studio" (``usage_metadata.job_name``), anything tagged
  ``application = migration-studio`` and the app's SDP pipelines. Needs
  SELECT on the billing system tables (see ``GRANT_SQL``).
* ``estimate`` — the app's own run history (``wf_run_history``): compute
  hours per run x an editable DBUs-per-hour x price-per-DBU assumption.
  Always available once a MetadataFlow exists; labelled as an estimate.

Pure Python (no Flask, no network) so it is unit-testable; queries are run
by ``routes/finops.py``.
"""
from __future__ import annotations

import datetime as _dt
import re

JOB_PREFIX = "Migration Studio"
APP_TAG = "migration-studio"

# Editable in the UI. List-price style placeholders, not a quote: serverless
# jobs DBU price and a small serverless job's DBU burn rate.
DEFAULT_ASSUMPTIONS = {"dbu_price": 0.45, "dbus_per_hour": 4.0}

GRANT_SQL = """-- Run as a metastore admin (replace <principal> with the user or the app's service principal)
GRANT USE CATALOG ON CATALOG system TO `<principal>`;
GRANT USE SCHEMA ON SCHEMA system.billing TO `<principal>`;
GRANT SELECT ON TABLE system.billing.usage TO `<principal>`;
GRANT SELECT ON TABLE system.billing.list_prices TO `<principal>`;"""

_STAGE_LABELS = {
    "extract": "Source extract",
    "landing_to_bronze": "Landing → Bronze",
    "bronze_to_silver": "Bronze → Silver",
    "dlt_bronze_silver": "SDP Bronze & Silver",
    "reconciliation": "Reconciliation",
    "cleanup": "Cleanup",
}
_PRODUCT_LABELS = {
    "JOBS": "Jobs compute", "DLT": "SDP pipelines", "SQL": "SQL warehouse",
    "APPS": "Databricks App", "MODEL_SERVING": "Model serving", "INTERACTIVE": "All-purpose compute",
}

# ── Genie routing ─────────────────────────────────────────────────────────────
COST_RX = re.compile(
    r"\b(cost|costs|costing|spend|spent|spending|price|pricing|priced|bill|billed|billing|invoice|"
    r"dbus?|budget|finops|expensive|cheap(?:er|est)?|savings?|chargeback|showback|burn rate|"
    r"how much (?:did|does|will|has|have)\b[^?]*\b(?:pay|charge))\b|\$\s?\d", re.I)


def is_cost_question(text: str) -> bool:
    return bool(COST_RX.search(text or ""))


# ── helpers ───────────────────────────────────────────────────────────────────

def _f(v, default=0.0) -> float:
    try:
        return float(v) if v is not None and v != "" else default
    except (TypeError, ValueError):
        return default


def _i(v) -> int:
    return int(_f(v))


def workspace_id_from_host(host: str) -> str:
    m = re.search(r"adb-(\d+)\.", host or "")
    return m.group(1) if m else ""


def table_from_workload(name: str) -> str:
    """'Migration Studio - <source> - dbo.Orders (Bronze & Silver)' -> 'dbo.Orders'."""
    n = re.sub(r"\s*\((?:Bronze & Silver|Bronze|Silver)\)\s*$", "", name or "").strip()
    if n.startswith(JOB_PREFIX):
        parts = [p.strip() for p in n.split(" - ")]
        return parts[-1] if len(parts) > 1 else n
    return n or "(unattributed)"


def clamp_days(days) -> int:
    d = _i(days)
    return d if d in (7, 30, 90, 180, 365) else 0          # 0 = all time


def clean_assumptions(params: dict | None) -> dict:
    a = dict(DEFAULT_ASSUMPTIONS)
    for k in a:
        v = _f((params or {}).get(k), a[k])
        if 0 < v < 1000:
            a[k] = v
    return a


# ── SQL builders (inputs are validated / numeric only) ────────────────────────

_IDENT = re.compile(r"^[A-Za-z0-9_\-]+$")


def run_history_sql(catalog: str, schema: str, days: int) -> str:
    if not (_IDENT.match(catalog or "") and _IDENT.match(schema or "")):
        raise ValueError("invalid metadata catalog/schema")
    where = f"WHERE started_at >= current_timestamp() - INTERVAL {int(days)} DAYS" if days else ""
    return (f"SELECT CAST(to_date(started_at) AS STRING) AS d, stage, full_table, status, "
            f"COUNT(*) AS runs, SUM(COALESCE(duration_sec, 0)) AS secs "
            f"FROM `{catalog}`.`{schema}`.`wf_run_history` {where} "
            f"GROUP BY 1, 2, 3, 4")


def billing_sql(workspace_id: str, days: int, pipeline_ids: list[str] | None = None) -> str:
    conds = [f"usage_metadata.job_name LIKE '{JOB_PREFIX}%'",
             f"custom_tags['application'] = '{APP_TAG}'"]
    ids = [p for p in (pipeline_ids or []) if re.match(r"^[0-9a-fA-F\-]{8,64}$", p)][:2000]
    if ids:
        conds.append("usage_metadata.dlt_pipeline_id IN (" + ", ".join(f"'{p}'" for p in ids) + ")")
    flt = []
    if re.match(r"^\d+$", workspace_id or ""):
        flt.append(f"u.workspace_id = '{workspace_id}'")
    if days:
        flt.append(f"u.usage_date >= date_sub(current_date(), {int(days)})")
    flt.append("(" + " OR ".join(conds) + ")")
    return f"""SELECT CAST(u.usage_date AS STRING) AS d,
       u.billing_origin_product AS product,
       COALESCE(u.usage_metadata.job_name, u.usage_metadata.dlt_pipeline_id, u.custom_tags['application']) AS workload,
       SUM(u.usage_quantity) AS dbus,
       SUM(u.usage_quantity * COALESCE(p.pricing.effective_list.default, p.pricing.default)) AS cost
FROM system.billing.usage u
LEFT JOIN system.billing.list_prices p
  ON p.sku_name = u.sku_name AND p.usage_unit = u.usage_unit
 AND u.usage_start_time >= p.price_start_time
 AND (p.price_end_time IS NULL OR u.usage_start_time < p.price_end_time)
WHERE {' AND '.join(flt)}
GROUP BY 1, 2, 3"""


# ── Summaries ─────────────────────────────────────────────────────────────────

def _top(d: dict, n=10, key="cost"):
    return sorted(d.values(), key=lambda x: x.get(key) or 0, reverse=True)[:n]


def _forecast(by_day: dict) -> dict:
    today = _dt.date.today()
    last7 = sum(v for k, v in by_day.items() if k >= (today - _dt.timedelta(days=7)).isoformat())
    last30 = sum(v for k, v in by_day.items() if k >= (today - _dt.timedelta(days=30)).isoformat())
    rate = last7 / 7 if last7 else last30 / 30
    return {"last_7d": round(last7, 2), "last_30d": round(last30, 2),
            "daily_run_rate": round(rate, 2), "next_30d": round(rate * 30, 2)}


def summarize_runs(rows: list[dict], assumptions: dict, days: int) -> dict:
    """Estimate mode: rows of (d, stage, full_table, status, runs, secs)."""
    a = clean_assumptions(assumptions)
    rate = a["dbu_price"] * a["dbus_per_hour"]           # $/hour
    tables, stages, by_day = {}, {}, {}
    runs = failed_runs = stuck = 0
    hours = failed_hours = 0.0
    for r in rows:
        n, h = _i(r.get("runs")), _f(r.get("secs")) / 3600.0
        status = (r.get("status") or "").lower()
        tbl = r.get("full_table") or "(no table)"
        stg = r.get("stage") or "other"
        cost = h * rate
        runs += n
        hours += h
        if status == "failed":
            failed_runs += n
            failed_hours += h
        if status in ("running", "created") and h == 0:
            stuck += n
        t = tables.setdefault(tbl, {"name": tbl, "runs": 0, "failed_runs": 0, "hours": 0.0, "cost": 0.0})
        t["runs"] += n
        t["hours"] += h
        t["cost"] += cost
        if status == "failed":
            t["failed_runs"] += n
        s = stages.setdefault(stg, {"name": _STAGE_LABELS.get(stg, stg), "runs": 0, "hours": 0.0, "cost": 0.0})
        s["runs"] += n
        s["hours"] += h
        s["cost"] += cost
        if r.get("d"):
            by_day[r["d"]] = by_day.get(r["d"], 0.0) + cost
    total = hours * rate
    out = {
        "mode": "estimate", "period_days": days, "currency": "USD", "assumptions": a,
        "totals": {
            "cost": round(total, 2), "dbus": round(hours * a["dbus_per_hour"], 2), "runs": runs,
            "compute_hours": round(hours, 2), "tables": len([t for t in tables if t != "(no table)"]),
            "cost_per_table": round(total / max(1, len(tables)), 2),
            "failed_runs": failed_runs, "failed_cost": round(failed_hours * rate, 2),
            "failed_pct": round(100 * failed_hours / hours, 1) if hours else 0.0,
            "success_rate": round(100 * (runs - failed_runs - stuck) / runs, 1) if runs else 0.0,
            "stuck_runs": stuck,
        },
        "by_category": [dict(x, cost=round(x["cost"], 2), hours=round(x["hours"], 2)) for x in _top(stages, 20)],
        "by_table": [dict(x, cost=round(x["cost"], 2), hours=round(x["hours"], 2)) for x in _top(tables, 10)],
        "by_day": [{"date": k, "cost": round(v, 2)} for k, v in sorted(by_day.items())],
        "forecast": _forecast(by_day),
    }
    out["recommendations"] = recommendations(out)
    return out


def summarize_billing(rows: list[dict], days: int, pipeline_names: dict | None = None) -> dict:
    """Actual mode: rows of (d, product, workload, dbus, cost)."""
    names = pipeline_names or {}
    tables, cats, by_day = {}, {}, {}
    total = dbus = 0.0
    for r in rows:
        c, q = _f(r.get("cost")), _f(r.get("dbus"))
        wl = names.get(r.get("workload"), r.get("workload")) or ""
        tbl = table_from_workload(wl)
        prod = r.get("product") or "OTHER"
        total += c
        dbus += q
        t = tables.setdefault(tbl, {"name": tbl, "dbus": 0.0, "cost": 0.0})
        t["dbus"] += q
        t["cost"] += c
        k = cats.setdefault(prod, {"name": _PRODUCT_LABELS.get(prod, prod.title()), "dbus": 0.0, "cost": 0.0})
        k["dbus"] += q
        k["cost"] += c
        if r.get("d"):
            by_day[r["d"]] = by_day.get(r["d"], 0.0) + c
    real_tables = [t for t in tables if t not in ("(unattributed)", APP_TAG)]
    out = {
        "mode": "actual", "period_days": days, "currency": "USD (list price)", "assumptions": None,
        "totals": {"cost": round(total, 2), "dbus": round(dbus, 2), "runs": None, "compute_hours": None,
                   "tables": len(real_tables), "cost_per_table": round(total / max(1, len(real_tables)), 2),
                   "failed_runs": None, "failed_cost": None, "failed_pct": None, "success_rate": None,
                   "stuck_runs": None},
        "by_category": [dict(x, cost=round(x["cost"], 2), dbus=round(x["dbus"], 2)) for x in _top(cats, 20)],
        "by_table": [dict(x, cost=round(x["cost"], 2), dbus=round(x["dbus"], 2)) for x in _top(tables, 10)],
        "by_day": [{"date": k, "cost": round(v, 2)} for k, v in sorted(by_day.items())],
        "forecast": _forecast(by_day),
    }
    out["recommendations"] = recommendations(out)
    return out


def recommendations(s: dict) -> list[str]:
    t, rec = s["totals"], []
    total = t.get("cost") or 0
    if not total:
        return ["No migration compute recorded in this period."]
    if t.get("failed_pct") and t["failed_pct"] >= 10:
        bad = [x["name"] for x in s["by_table"] if x.get("failed_runs")][:3]
        rec.append(f"{t['failed_pct']}% of compute (~${t['failed_cost']:,.2f}) was spent on failed runs"
                   + (f" — fix the top failing tables first: {', '.join(bad)}." if bad else "."))
    if s["by_table"]:
        top = s["by_table"][0]
        share = 100 * (top.get("cost") or 0) / total
        if share >= 30 and len(s["by_table"]) > 1:
            rec.append(f"{top['name']} drives {share:.0f}% of migration cost — consider incremental (watermark/CDC) "
                       f"loads or splitting it into partitions.")
    if t.get("stuck_runs"):
        rec.append(f"{t['stuck_runs']} run(s) never reported completion (still 'running') — check for orphaned "
                   f"jobs so they don't keep consuming compute.")
    f = s.get("forecast") or {}
    if f.get("last_7d") == 0:
        rec.append("No migration activity in the last 7 days, so there is no ongoing migration spend.")
    elif f.get("next_30d"):
        rec.append(f"At the current run rate the next 30 days of migration cost ≈ ${f['next_30d']:,.2f}.")
    if s["mode"] == "estimate":
        rec.append("These are estimates from run duration. Grant read access to system.billing to see actual "
                   "list-price cost per workload.")
    return rec


# ── Genie context ─────────────────────────────────────────────────────────────

FINOPS_SYSTEM_PROMPT = """You are the FinOps assistant inside DBX Migration Studio.
SCOPE: answer cost / spend / DBU / budget questions ONLY about this migration's workloads
(source extracts, Bronze/Silver loads, SDP pipelines, reconciliation and validation runs created by
Migration Studio). If the user asks about costs outside the migration (the whole workspace bill, other
teams' jobs, cloud subscription invoices, personal spending), say politely that FinOps here only covers
migration workloads and suggest what migration cost question they can ask instead.
Use ONLY the numbers in the FINOPS DATA below; never invent figures. State whether the figures are
ACTUAL (system.billing list price) or ESTIMATED (run hours x assumptions) and give the assumptions for
estimates. Lead with a one-line direct answer, then a short breakdown (markdown table if helpful) and
one or two concrete savings suggestions when relevant. Currency is USD."""


def chat_context(s: dict) -> str:
    t = s["totals"]
    lines = [f"FINOPS DATA (mode={s['mode'].upper()}, period={'all time' if not s['period_days'] else str(s['period_days']) + ' days'})"]
    if s.get("assumptions"):
        a = s["assumptions"]
        lines.append(f"Assumptions: ${a['dbu_price']}/DBU x {a['dbus_per_hour']} DBU/hour of run time.")
    lines.append("Totals: " + ", ".join(f"{k}={v}" for k, v in t.items() if v is not None))
    lines.append("By category: " + "; ".join(f"{c['name']} ${c['cost']:,.2f}" for c in s["by_category"]))
    lines.append("Top tables: " + "; ".join(
        f"{x['name']} ${x['cost']:,.2f}" + (f" ({x['runs']} runs, {x.get('failed_runs', 0)} failed, {x['hours']} h)"
                                             if "runs" in x else f" ({x.get('dbus', 0)} DBU)")
        for x in s["by_table"]))
    recent = s["by_day"][-30:]
    if recent:
        lines.append("Daily cost (latest 30 active days): " + ", ".join(f"{d['date']} ${d['cost']:,.2f}" for d in recent))
    lines.append("Forecast: " + ", ".join(f"{k}={v}" for k, v in (s.get("forecast") or {}).items()))
    lines.append("Recommendations: " + " | ".join(s.get("recommendations") or []))
    return "\n".join(lines)


def fallback_answer(question: str, s: dict) -> str:
    """Deterministic answer when no model endpoint is reachable."""
    t = s["totals"]
    kind = "Actual (system.billing list price)" if s["mode"] == "actual" else "Estimated from run time"
    rows = "\n".join(f"| {x['name']} | ${x['cost']:,.2f} |" for x in s["by_table"][:5])
    return (f"**Migration cost: ${t['cost']:,.2f}** ({kind}, "
            f"{'all time' if not s['period_days'] else str(s['period_days']) + ' days'}).\n\n"
            f"| Top tables | Cost |\n|---|---|\n{rows}\n\n"
            + "\n".join(f"- {r}" for r in s.get("recommendations", [])[:3]))
