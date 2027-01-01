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
import json
import re

JOB_PREFIX = "Migration Studio"
APP_TAG = "migration-studio"

# Editable in the UI. List-price style placeholders, not a quote: serverless
# jobs DBU price and a small serverless job's DBU burn rate.
DEFAULT_ASSUMPTIONS = {"dbu_price": 0.45, "dbus_per_hour": 4.0}
# Price per 1M tokens for the app's own model calls (AI convert, Validate
# review, Genie / FinOps chat). Placeholders in the range of a Sonnet-class
# pay-per-token list price; the UI labels them as assumptions.
DEFAULT_AI_PRICES = {"ai_in_price": 3.0, "ai_out_price": 15.0}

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


_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
MAX_RANGE_DAYS = 3660


def parse_period(src: dict | None) -> dict:
    """Preset (``days``) or custom (``start``/``end`` as YYYY-MM-DD, inclusive).

    A custom range wins when either date is given; an invalid one raises
    ValueError instead of silently falling back to a preset (that silent
    fallback is how a page ends up showing a different period than selected).
    """
    src = src or {}
    win = parse_windows(src.get("batches"))
    p = _parse_dates(src)
    if win:
        p = dict(p, windows=win, label=p["label"] + f" · {len(win)} batch" + ("es" if len(win) > 1 else ""))
    tz = str(src.get("tz") or "").strip()
    if tz and re.fullmatch(r"[A-Za-z0-9_+\-/]{1,64}", tz):
        p = dict(p, tz=tz)
    return p


def parse_windows(raw) -> list:
    """``batches`` = "start-end,start-end" (epoch seconds) -> [(s, e)]; invalid parts raise."""
    raw = str(raw or "").strip()
    if not raw or raw.lower() == "all":
        return []
    out = []
    for part in raw.split(",")[:100]:
        m = re.fullmatch(r"\s*(\d{9,11})-(\d{9,11})\s*", part)
        if not m:
            raise ValueError("Invalid batch filter.")
        a, b = int(m.group(1)), int(m.group(2))
        out.append((min(a, b), max(a, b)))
    return sorted(set(out))


def _parse_dates(src: dict) -> dict:
    s, e = str(src.get("start") or "").strip(), str(src.get("end") or "").strip()
    if s or e:
        if not (_DATE.match(s) and _DATE.match(e)):
            raise ValueError("Custom range needs a start and an end date (YYYY-MM-DD).")
        try:
            ds, de = _dt.date.fromisoformat(s), _dt.date.fromisoformat(e)
        except ValueError:
            raise ValueError("Custom range has an invalid date.")
        if ds > de:
            ds, de = de, ds
        if (de - ds).days > MAX_RANGE_DAYS:
            raise ValueError("Custom range is limited to 10 years.")
        return {"kind": "custom", "days": 0, "start": ds.isoformat(), "end": de.isoformat(),
                "label": f"{ds.isoformat()} to {de.isoformat()}"}
    d = clamp_days(src.get("days", 0))
    return {"kind": "preset", "days": d, "start": None, "end": None,
            "label": f"last {d} days" if d else "all time (migration to date)"}


def _as_period(p) -> dict:
    return p if isinstance(p, dict) else parse_period({"days": p})


def period_key(p) -> tuple:
    p = _as_period(p)
    return (p["kind"], p["days"], p["start"], p["end"], tuple(p.get("windows") or ()), p.get("tz") or "")


def span_days(p, active_dates=None, today: _dt.date | None = None) -> int:
    """Calendar days the selected period covers (up to today) — the forecast's denominator."""
    p, today = _as_period(p), today or _dt.date.today()
    if p["kind"] == "custom":
        start, end = _dt.date.fromisoformat(p["start"]), min(_dt.date.fromisoformat(p["end"]), today)
        return max(1, (end - start).days + 1)
    if p["days"]:
        return p["days"]
    dates = sorted(d for d in (active_dates or []) if d)
    if not dates:
        return 1
    try:
        return max(1, (today - _dt.date.fromisoformat(dates[0][:10])).days + 1)
    except ValueError:
        return 1


def _ts_filter(col: str, p) -> str:
    """SQL predicate on a TIMESTAMP column for the period ('' = no filter). Inputs are validated."""
    p = _as_period(p)
    base = _date_filter(col, p)
    win = p.get("windows") or []
    if not win:
        return base
    ors = " OR ".join(f"unix_timestamp({col}) BETWEEN {int(a)} AND {int(b)}" for a, b in win)
    return f"({base}) AND ({ors})" if base else f"({ors})"


def without_windows(p) -> dict:
    p = dict(_as_period(p))
    p.pop("windows", None)
    return p


def _date_filter(col: str, p) -> str:
    if p["kind"] == "custom":
        return f"to_date({col}) BETWEEN DATE'{p['start']}' AND DATE'{p['end']}'"
    if p["days"]:
        return f"{col} >= current_timestamp() - INTERVAL {int(p['days'])} DAYS"
    return ""


def clean_assumptions(params: dict | None) -> dict:
    a = dict(DEFAULT_ASSUMPTIONS, **DEFAULT_AI_PRICES)
    for k in a:
        v = _f((params or {}).get(k), a[k])
        if 0 < v < 1000:
            a[k] = v
    return a


# ── SQL builders (inputs are validated / numeric only) ────────────────────────

_IDENT = re.compile(r"^[A-Za-z0-9_\-]+$")


def _check_ident(catalog: str, schema: str) -> None:
    if not (_IDENT.match(catalog or "") and _IDENT.match(schema or "")):
        raise ValueError("invalid metadata catalog/schema")


# The migration notebook writes one wf_run_history row per stage (extract, dlt_bronze_silver) but stamps
# every row of a pipeline run with the same started_at / completed_at / duration_sec -- the whole run's.
# Summing them counts that time once per stage (2x). ``_RUN_K`` = rows sharing a run window; each row
# carries duration / k, and table-level runs count each window once.
_RUN_KEY = "full_table, COALESCE(CAST(started_at AS STRING), CAST(run_id AS STRING)), CAST(completed_at AS STRING)"
_RUN_K = f"COUNT(*) OVER (PARTITION BY {_RUN_KEY})"


def run_history_sql(catalog: str, schema: str, period) -> str:
    _check_ident(catalog, schema)
    cond = _ts_filter("started_at", period)
    where = f"WHERE {cond}" if cond else ""
    return (f"SELECT CAST(to_date(started_at) AS STRING) AS d, stage, full_table, status, "
            f"COUNT(*) AS runs, SUM(COALESCE(duration_sec, 0) / k) AS secs, "
            f"SUM(1.0 / k) AS table_runs, SUM(CASE WHEN anyfail = 1 THEN 1.0 / k ELSE 0 END) AS table_failed "
            f"FROM (SELECT started_at, stage, full_table, status, duration_sec, {_RUN_K} AS k, "
            f"MAX(CASE WHEN lower(status) = 'failed' THEN 1 ELSE 0 END) OVER (PARTITION BY {_RUN_KEY}) AS anyfail "
            f"FROM `{catalog}`.`{schema}`.`wf_run_history` {where}) h "
            f"GROUP BY 1, 2, 3, 4")


def volume_sql(catalog: str, schema: str, period) -> str:
    """Rows moved per table and stage by successful runs in the period."""
    _check_ident(catalog, schema)
    cond = _ts_filter("started_at", period)
    return (f"SELECT full_table, stage, COUNT(*) AS runs, SUM(COALESCE(rows_processed, 0)) AS rows_n "
            f"FROM `{catalog}`.`{schema}`.`wf_run_history` WHERE lower(status) = 'success'"
            + (f" AND {cond}" if cond else "") + " GROUP BY 1, 2")


def columns_sql(catalog: str, schema: str) -> str:
    """Column count and source row estimate per table, saved by source discovery."""
    _check_ident(catalog, schema)
    return (f"SELECT lower(COALESCE(NULLIF(full_name, ''), concat_ws('.', table_schema, table_name))) AS t, "
            f"MAX(COALESCE(col_count, 0)) AS cols, MAX(COALESCE(row_estimate, 0)) AS row_estimate "
            f"FROM `{catalog}`.`{schema}`.`wf_source_tables` GROUP BY 1")


def billing_sql(workspace_id: str, period, pipeline_ids: list[str] | None = None) -> str:
    p = _as_period(period)
    conds = [f"usage_metadata.job_name LIKE '{JOB_PREFIX}%'",
             f"custom_tags['application'] = '{APP_TAG}'"]
    ids = [p for p in (pipeline_ids or []) if re.match(r"^[0-9a-fA-F\-]{8,64}$", p)][:2000]
    if ids:
        conds.append("usage_metadata.dlt_pipeline_id IN (" + ", ".join(f"'{p}'" for p in ids) + ")")
    flt = []
    if re.match(r"^\d+$", workspace_id or ""):
        flt.append(f"u.workspace_id = '{workspace_id}'")
    if p["kind"] == "custom":
        flt.append(f"u.usage_date BETWEEN DATE'{p['start']}' AND DATE'{p['end']}'")
    elif p["days"]:
        flt.append(f"u.usage_date >= date_sub(current_date(), {int(p['days'])})")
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


def _forecast(by_day: dict, period=0) -> dict:
    """Next 30 days at the selected period's pace (period cost / calendar days covered).

    ``last_7d`` / ``last_30d`` / ``last_active`` are reported alongside so the
    UI can say when the pace is historical (no recent runs) rather than current.
    """
    today = _dt.date.today()
    last7 = sum(v for k, v in by_day.items() if k >= (today - _dt.timedelta(days=7)).isoformat())
    last30 = sum(v for k, v in by_day.items() if k >= (today - _dt.timedelta(days=30)).isoformat())
    span = span_days(period, list(by_day))
    rate = sum(by_day.values()) / span
    return {"last_7d": round(last7, 2), "last_30d": round(last30, 2),
            "daily_run_rate": round(rate, 2), "next_30d": round(rate * 30, 2),
            "basis_days": span, "last_active": max(by_day) if by_day else None}


def _period_fields(period) -> dict:
    p = _as_period(period)
    return {"period": p, "period_days": p["days"], "period_label": p["label"]}


def summarize_runs(rows: list[dict], assumptions: dict, period) -> dict:
    """Estimate mode: rows of (d, stage, full_table, status, runs, secs)."""
    a = clean_assumptions(assumptions)
    rate = a["dbu_price"] * a["dbus_per_hour"]           # $/hour
    tables, stages, by_day = {}, {}, {}
    runs = failed_runs = stuck = 0
    hours = failed_hours = 0.0
    for r in rows:
        n, h = _i(r.get("runs")), _f(r.get("secs")) / 3600.0
        status = (r.get("status") or "").lower()
        # Pipeline runs (one per run window, see run_history_sql); older callers pass stage rows only.
        tr = _f(r.get("table_runs"), n) if r.get("table_runs") is not None else float(n)
        tf = (_f(r.get("table_failed")) if r.get("table_failed") is not None
              else (float(n) if status == "failed" else 0.0))
        tbl = r.get("full_table") or "(no table)"
        stg = r.get("stage") or "other"
        cost = h * rate
        runs += tr
        hours += h
        failed_runs += tf
        if status == "failed":
            failed_hours += h
        if status in ("running", "created") and h == 0:
            stuck += tr
        t = tables.setdefault(tbl, {"name": tbl, "runs": 0.0, "failed_runs": 0.0, "hours": 0.0, "cost": 0.0})
        t["runs"] += tr
        t["hours"] += h
        t["cost"] += cost
        t["failed_runs"] += tf
        s = stages.setdefault(stg, {"name": _STAGE_LABELS.get(stg, stg), "runs": 0, "hours": 0.0, "cost": 0.0})
        s["runs"] += n
        s["hours"] += h
        s["cost"] += cost
        if r.get("d"):
            by_day[r["d"]] = by_day.get(r["d"], 0.0) + cost
    total = hours * rate
    runs, failed_runs, stuck = int(round(runs)), int(round(failed_runs)), int(round(stuck))
    for t in tables.values():
        t["runs"], t["failed_runs"] = int(round(t["runs"])), int(round(t["failed_runs"]))
    out = {
        "mode": "estimate", **_period_fields(period), "currency": "USD", "assumptions": a,
        "totals": {
            "cost": round(total, 2), "dbus": round(hours * a["dbus_per_hour"], 2), "runs": runs,
            "compute_hours": round(hours, 2), "total_time_sec": int(round(hours * 3600)),
            "tables": len([t for t in tables if t != "(no table)"]),
            "cost_per_table": round(total / max(1, len(tables)), 2),
            "failed_runs": failed_runs, "failed_cost": round(failed_hours * rate, 2),
            "failed_pct": round(100 * failed_hours / hours, 1) if hours else 0.0,
            "success_rate": round(100 * (runs - failed_runs - stuck) / runs, 1) if runs else 0.0,
            "stuck_runs": stuck,
        },
        "by_category": [dict(x, cost=round(x["cost"], 2), hours=round(x["hours"], 2)) for x in _top(stages, 20)],
        "by_table": [dict(x, cost=round(x["cost"], 2), hours=round(x["hours"], 2)) for x in _top(tables, 10)],
        # Every table (the page lists the top 10; the Excel export lists all).
        "by_table_all": [dict(x, cost=round(x["cost"], 2), hours=round(x["hours"], 2))
                         for x in _top(tables, len(tables))],
        "by_day": [{"date": k, "cost": round(v, 2)} for k, v in sorted(by_day.items())],
        "forecast": _forecast(by_day, period),
    }
    out["recommendations"] = recommendations(out)
    return out


def summarize_billing(rows: list[dict], period, pipeline_names: dict | None = None) -> dict:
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
        "mode": "actual", **_period_fields(period), "currency": "USD (list price)", "assumptions": None,
        "totals": {"cost": round(total, 2), "dbus": round(dbus, 2), "runs": None, "compute_hours": None,
                   "tables": len(real_tables), "cost_per_table": round(total / max(1, len(real_tables)), 2),
                   "failed_runs": None, "failed_cost": None, "failed_pct": None, "success_rate": None,
                   "stuck_runs": None},
        "by_category": [dict(x, cost=round(x["cost"], 2), dbus=round(x["dbus"], 2)) for x in _top(cats, 20)],
        "by_table": [dict(x, cost=round(x["cost"], 2), dbus=round(x["dbus"], 2)) for x in _top(tables, 10)],
        "by_table_all": [dict(x, cost=round(x["cost"], 2), dbus=round(x["dbus"], 2))
                         for x in _top(tables, len(tables))],
        "by_day": [{"date": k, "cost": round(v, 2)} for k, v in sorted(by_day.items())],
        "forecast": _forecast(by_day, period),
    }
    out["recommendations"] = recommendations(out)
    return out


# Stage whose rows_processed counts as "rows migrated" for a table (first one
# with rows wins), so the extract and the Bronze/Silver load of the same rows
# are not added twice.
_ROW_STAGES = ("extract", "landing_to_bronze", "dlt_bronze_silver", "bronze_to_silver")


def _tkey(name) -> str:
    """'[ECOM].[Shipments]' / 'cat.ecom.shipments' / 'ecom.shipments' -> 'ecom.shipments'."""
    n = re.sub(r"[\[\]`\"]", "", str(name or "")).strip().lower()
    return ".".join(n.split(".")[-2:]) if n else ""


def attach_volume(s: dict, volume_rows: list[dict] | None, column_rows: list[dict] | None,
                  note: str = "") -> dict:
    """Add rows migrated and columns to the summary totals and to each listed table.

    ``volume_rows``: (full_table, stage, runs, rows_n) from successful runs in the period.
    ``column_rows``: (t, cols, row_estimate) from wf_source_tables (lower-case schema.table).
    """
    stages: dict = {}                       # table -> stage -> [rows, runs]
    for r in volume_rows or []:
        k = _tkey(r.get("full_table"))
        if not k:
            continue
        v = stages.setdefault(k, {}).setdefault(r.get("stage") or "other", [0, 0])
        v[0] += _i(r.get("rows_n"))
        v[1] += _i(r.get("runs"))
    per_rows, loads = {}, 0
    for k, st in stages.items():
        stg = next((x for x in _ROW_STAGES if st.get(x, [0])[0]), None) \
            or max(st, key=lambda x: st[x][0])
        per_rows[k] = st[stg][0]
        loads += st[stg][1]
    cols = {}
    for r in column_rows or []:
        k = _tkey(r.get("t"))
        if k:
            cols[k] = (_i(r.get("cols")), _i(r.get("row_estimate")))
    t = s["totals"]
    total_rows = sum(per_rows.values())
    matched = [k for k in per_rows if cols.get(k, (0, 0))[0] > 0]
    total_cols = sum(cols[k][0] for k in matched)
    cost = t.get("cost") or 0
    t.update({
        "rows": total_rows if stages else None,
        "row_tables": len(per_rows),
        "successful_loads": loads if stages else None,
        "cost_per_million_rows": round(cost / (total_rows / 1e6), 4) if total_rows else None,
        "columns": total_cols if matched else None,
        "column_tables": len(matched),
        "avg_columns": round(total_cols / len(matched), 1) if matched else None,
    })
    for x in (s.get("by_table") or []) + (s.get("by_table_all") or []):
        k = _tkey(x.get("name"))
        x["rows"] = per_rows.get(k)
        c = cols.get(k, (0, 0))[0]
        x["columns"] = c or None
    s["volume"] = {"rows_source": "wf_run_history.rows_processed (successful runs, one stage per table)",
                   "columns_source": "wf_source_tables.col_count (saved source discovery)", "note": note}
    return s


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
    if f.get("next_30d"):
        rec.append(f"If migration continues at this period's pace (${f['daily_run_rate']:,.2f}/day over "
                   f"{f.get('basis_days')} days), the next 30 days cost ≈ ${f['next_30d']:,.2f}.")
    if f.get("last_7d") == 0:
        rec.append("No migration runs in the last 7 days" + (f" (last activity {f['last_active']})" if f.get("last_active") else "")
                   + ", so nothing is being spent right now; the forecast only applies if runs resume.")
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


def _label(s: dict) -> str:
    return s.get("period_label") or ("all time" if not s.get("period_days") else f"last {s['period_days']} days")


def period_instruction(s: dict) -> str:
    return (f"SELECTED PERIOD: {_label(s)}. Answer for this period only, using the FINOPS DATA below. "
            "Earlier messages in this conversation may describe other periods — do not reuse their figures. "
            "Name the period in your first line.")


def chat_context(s: dict) -> str:
    t = s["totals"]
    lines = [f"FINOPS DATA (mode={s['mode'].upper()}, selected period={_label(s)})"]
    if s.get("assumptions"):
        a = s["assumptions"]
        lines.append(f"Assumptions: ${a['dbu_price']}/DBU x {a['dbus_per_hour']} DBU/hour of run time.")
    lines.append("Totals: " + ", ".join(f"{k}={v}" for k, v in t.items() if v is not None))
    lines.append("By category: " + "; ".join(f"{c['name']} ${c['cost']:,.2f}" for c in s["by_category"]))
    lines.append("Top tables: " + "; ".join(
        f"{x['name']} ${x['cost']:,.2f}" + (f" ({x['runs']} runs, {x.get('failed_runs', 0)} failed, {x['hours']} h)"
                                             if "runs" in x else f" ({x.get('dbus', 0)} DBU)")
        + (f" [{x['rows']:,} rows" + (f", {x['columns']} columns]" if x.get("columns") else "]") if x.get("rows") is not None else "")
        for x in s["by_table"]))
    recent = s["by_day"][-30:]
    if recent:
        lines.append("Daily cost (latest 30 active days): " + ", ".join(f"{d['date']} ${d['cost']:,.2f}" for d in recent))
    lines.append("Forecast (next 30 days at this period's pace): "
                 + ", ".join(f"{k}={v}" for k, v in (s.get("forecast") or {}).items()))
    ai = s.get("ai") or {}
    if ai:
        lines.append(f"AI model usage ({'MEASURED tokens' if ai.get('measured') else 'no metered usage'}, "
                     f"priced at ${ai['prices']['in']}/1M input and ${ai['prices']['out']}/1M output tokens — price is an assumption): "
                     f"calls={ai.get('calls', 0)}, prompt_tokens={ai.get('prompt_tokens', 0)}, "
                     f"completion_tokens={ai.get('completion_tokens', 0)}, cost=${ai.get('cost', 0):,.2f}; "
                     + "; ".join(f"{x['name']} {x['calls']} calls ${x['cost']:,.2f}" for x in ai.get("by_feature") or []))
    lines.append("Recommendations: " + " | ".join(s.get("recommendations") or []))
    return "\n".join(lines)


def fallback_answer(question: str, s: dict) -> str:
    """Deterministic answer when no model endpoint is reachable."""
    t = s["totals"]
    kind = "Actual (system.billing list price)" if s["mode"] == "actual" else "Estimated from run time"
    rows = "\n".join(f"| {x['name']} | ${x['cost']:,.2f} |" for x in s["by_table"][:5])
    return (f"**Migration cost: ${t['cost']:,.2f}** ({kind}, {_label(s)}).\n\n"
            f"| Top tables | Cost |\n|---|---|\n{rows}\n\n"
            + "\n".join(f"- {r}" for r in s.get("recommendations", [])[:3]))


# ── AI model usage (Genie / FM chat, AI convert, Validate review) ─────────────

AI_FEATURE_LABELS = {
    "ai_convert": "AI SQL → PySpark conversion",
    "validate_review": "AI validation review",
    "genie_chat": "Genie / model chat",
    "finops_chat": "FinOps chat",
    "other": "Other model calls",
}


def ai_usage_sql(catalog: str, schema: str, period) -> str:
    _check_ident(catalog, schema)
    cond = _ts_filter("ts", period)
    where = f"WHERE {cond}" if cond else ""
    return (f"SELECT feature, model, COUNT(*) AS calls, SUM(COALESCE(prompt_tokens, 0)) AS prompt_tokens, "
            f"SUM(COALESCE(completion_tokens, 0)) AS completion_tokens "
            f"FROM `{catalog}`.`{schema}`.`wf_ai_usage_log` {where} GROUP BY 1, 2")


def summarize_ai(rows: list[dict], assumptions: dict | None, source: str | None, note: str = "") -> dict:
    """Measured token counts x assumed price per 1M tokens."""
    a = clean_assumptions(assumptions)
    pin, pout = a["ai_in_price"], a["ai_out_price"]
    feats: dict = {}
    calls = pt = ct = 0
    for r in rows or []:
        n, p, c = _i(r.get("calls")), _i(r.get("prompt_tokens")), _i(r.get("completion_tokens"))
        f = r.get("feature") if r.get("feature") in AI_FEATURE_LABELS else "other"
        x = feats.setdefault(f, {"feature": f, "name": AI_FEATURE_LABELS[f], "calls": 0,
                                 "prompt_tokens": 0, "completion_tokens": 0, "cost": 0.0})
        x["calls"] += n
        x["prompt_tokens"] += p
        x["completion_tokens"] += c
        x["cost"] += p / 1e6 * pin + c / 1e6 * pout
        calls, pt, ct = calls + n, pt + p, ct + c
    cost = pt / 1e6 * pin + ct / 1e6 * pout
    return {"measured": bool(calls), "source": source if calls else None, "note": note,
            "calls": calls, "prompt_tokens": pt, "completion_tokens": ct, "cost": round(cost, 2),
            "prices": {"in": pin, "out": pout},
            "by_feature": sorted((dict(x, cost=round(x["cost"], 2)) for x in feats.values()),
                                 key=lambda x: x["cost"], reverse=True)}


# ── Estimator calibration (from the app's own run history) ────────────────────

def calibration_sql(catalog: str, schema: str) -> str:
    """All-time stage durations of finished runs; percentiles give the low/high band."""
    _check_ident(catalog, schema)
    # secs = duration / rows sharing the run window (see run_history_sql), so per-stage means add up
    # to the pipeline's real time instead of counting it once per stage.
    return (f"SELECT stage, CASE WHEN lower(COALESCE(load_type, '')) RLIKE 'incr|cdc|delta|watermark' "
            f"THEN 'incremental' ELSE 'full' END AS load_type, lower(status) AS status, "
            f"COUNT(*) AS runs, COUNT(DISTINCT full_table) AS tables, SUM(secs) AS secs, "
            f"SUM(COALESCE(rows_processed, 0)) AS rows_processed, "
            f"percentile_approx(secs, 0.25) AS p25, percentile_approx(secs, 0.75) AS p75 "
            f"FROM (SELECT stage, load_type, status, full_table, rows_processed, duration_sec / {_RUN_K} AS secs "
            f"FROM `{catalog}`.`{schema}`.`wf_run_history` WHERE duration_sec > 0 "
            f"AND lower(status) IN ('success', 'failed')) h GROUP BY 1, 2, 3")


# Used when there is no successful run history yet (labelled "assumed").
DEFAULT_TABLE_HOURS = {"low": 0.08, "expected": 0.15, "high": 0.30}


def build_calibration(rows: list[dict], ai_rows: list[dict] | None = None) -> dict:
    """Per-table hours (sum of each stage's mean / p25 / p75 duration) for full
    and incremental loads, the failed-run overhead and AI tokens per call."""
    per = {"full": {"low": 0.0, "expected": 0.0, "high": 0.0}, "incremental": {"low": 0.0, "expected": 0.0, "high": 0.0}}
    seen = {"full": False, "incremental": False}
    ok_secs = bad_secs = 0.0
    runs = rows_n = extract_secs = 0
    stages = []
    for r in rows or []:
        secs, n = _f(r.get("secs")), _i(r.get("runs"))
        if r.get("status") == "failed":
            bad_secs += secs
            continue
        if r.get("status") != "success" or n <= 0 or secs <= 0:
            continue
        lt = "incremental" if r.get("load_type") == "incremental" else "full"
        mean = secs / n / 3600
        p25 = _f(r.get("p25"), mean * 3600 * 0.6) / 3600
        p75 = _f(r.get("p75"), mean * 3600 * 1.6) / 3600
        per[lt]["low"] += min(p25, mean)
        per[lt]["expected"] += mean
        per[lt]["high"] += max(p75, mean)
        seen[lt] = True
        ok_secs += secs
        runs += n
        if r.get("stage") == "extract":
            rows_n += _i(r.get("rows_processed"))
            extract_secs += secs
        stages.append({"stage": _STAGE_LABELS.get(r.get("stage"), r.get("stage")), "load_type": lt,
                       "runs": n, "mean_min": round(mean * 60, 1)})
    if not seen["full"]:
        per["full"] = dict(DEFAULT_TABLE_HOURS)
    if not seen["incremental"]:
        per["incremental"] = dict(per["full"])      # same stages; volume term differs
    failed_share = bad_secs / (ok_secs + bad_secs) if (ok_secs + bad_secs) else 0.0
    # Mean tokens per call by feature (measured), for the AI line of the estimator.
    tok = {}
    for r in ai_rows or []:
        n = _i(r.get("calls"))
        if n:
            f = r.get("feature") or "other"
            t = tok.setdefault(f, [0, 0, 0])
            t[0] += n
            t[1] += _i(r.get("prompt_tokens"))
            t[2] += _i(r.get("completion_tokens"))
    return {
        "measured": seen["full"], "incremental_measured": seen["incremental"], "successful_runs": runs,
        "table_hours": {k: {b: round(v, 4) for b, v in d.items()} for k, d in per.items()},
        "failed_share": round(min(failed_share, 0.5), 4),
        "rows_per_hour": round(rows_n / (extract_secs / 3600)) if extract_secs and rows_n else None,
        "stages": stages,
        "ai_tokens": {f: {"calls": t[0], "in": round(t[1] / t[0]), "out": round(t[2] / t[0])} for f, t in tok.items()},
    }


# ── Workload estimator + ROI (pure) ───────────────────────────────────────────

SOURCE_PROFILES = {
    "database": {"label": "Database via JDBC (SQL Server, Azure SQL, Synapse, Oracle, Teradata, Snowflake, Redshift)", "factor": 1.0},
    "lakeflow": {"label": "Lakeflow Connect (managed connector)", "factor": 1.0},
    "files": {"label": "Files (ADLS / Volume / SharePoint)", "factor": 2.0},
    "sap": {"label": "SAP via ADLS landing", "factor": 1.5},
    "saas_api": {"label": "SaaS / REST API", "factor": 0.25},
}

# Every value is editable in the UI and shown as "assumed".
DEFAULT_ESTIMATOR = {
    "gb_per_hour": 25.0,             # sustained throughput per table, database source
    "concurrency": 4,                # tables running at once (wall-clock runtime only)
    "incremental_runs": 30,          # incremental loads after the initial full load
    "change_pct": 5.0,               # % of volume changed per incremental run
    "tokens_in_per_object": 8000,    # AI convert + validation review, per SQL object
    "tokens_out_per_object": 5000,
    "tokens_in_per_question": 3000,  # Genie / FinOps chat
    "tokens_out_per_question": 600,
}
DEFAULT_ROI = {
    "manual_hours_per_table": 6.0,   # hand-built extract + Bronze/Silver pipeline + testing + reconciliation
    "manual_hours_per_object": 4.0,  # hand rewrite of a SQL view / procedure to PySpark + testing
    "studio_hours_per_table": 1.0,   # configure, run, reconcile and review in Migration Studio
    "studio_hours_per_object": 1.5,  # review and fix the AI conversion, check its validation
    "hourly_rate": 90.0,             # blended engineer rate, USD
}
SCENARIOS = [(10, 50.0), (20, 200.0), (100, 1024.0)]
_BANDS = {"low": (1.5, 0.0, 0.75), "expected": (1.0, 1.0, 1.0), "high": (0.5, 2.0, 1.5)}   # throughput x, retry x, AI x


def _num(src, key, default, lo, hi):
    v = _f((src or {}).get(key), default)
    return default if not (lo <= v <= hi) else v


def clean_estimator_inputs(src: dict | None) -> dict:
    src = src or {}
    tables = int(_num(src, "tables", 10, 1, 100000))
    per_table = str(src.get("gb_mode") or "") == "per_table"
    gb_in = _num(src, "gb", 50.0, 0, 10_000_000)
    out = {
        "tables": tables, "gb_mode": "per_table" if per_table else "total", "gb": gb_in,
        "total_gb": round(gb_in * tables if per_table else gb_in, 3),
        "source": src.get("source") if src.get("source") in SOURCE_PROFILES else "database",
        "load_type": "incremental" if src.get("load_type") == "incremental" else "full",
        "sql_objects": int(_num(src, "sql_objects", 10, 0, 100000)),
        "questions": int(_num(src, "questions", 100, 0, 1_000_000)),
    }
    for k, v in DEFAULT_ESTIMATOR.items():
        hi = 100 if k == "change_pct" else 10_000_000
        lo = 0 if k == "change_pct" else (1 if isinstance(v, int) else 0.001)
        out[k] = _num(src, k, v, lo, hi)
    out["concurrency"] = int(out["concurrency"])
    out["incremental_runs"] = int(out["incremental_runs"])
    for k, v in DEFAULT_ROI.items():
        out[k] = _num(src, k, v, 0, 100000)
    return out


def _band(inp: dict, cal: dict, a: dict, band: str, tok: dict) -> dict:
    thr_x, retry_x, ai_x = _BANDS[band]
    tables, incr = inp["tables"], inp["load_type"] == "incremental"
    th = cal["table_hours"]
    overhead = tables * th["full"][band]
    volume = inp["total_gb"]
    if incr:
        overhead += tables * inp["incremental_runs"] * th["incremental"][band]
        volume += inp["total_gb"] * inp["change_pct"] / 100 * inp["incremental_runs"]
    thr = inp["gb_per_hour"] * SOURCE_PROFILES[inp["source"]]["factor"] * thr_x
    fs = cal.get("failed_share") or 0.0
    retry = 1 + retry_x * fs / (1 - fs)
    hours = (overhead + volume / thr) * retry
    dbus = hours * a["dbus_per_hour"]
    compute = dbus * a["dbu_price"]
    ai_in = (inp["sql_objects"] * tok["obj_in"] + inp["questions"] * tok["q_in"]) * ai_x
    ai_out = (inp["sql_objects"] * tok["obj_out"] + inp["questions"] * tok["q_out"]) * ai_x
    ai = ai_in / 1e6 * a["ai_in_price"] + ai_out / 1e6 * a["ai_out_price"]
    return {"compute_hours": round(hours, 2), "elapsed_hours": round(hours / max(1, min(inp["concurrency"], tables)), 2),
            "dbus": round(dbus, 1), "compute_cost": round(compute, 2), "ai_tokens": int(ai_in + ai_out),
            "ai_cost": round(ai, 2), "total_cost": round(compute + ai, 2)}


def _tokens(inp: dict, cal: dict) -> tuple[dict, list]:
    """Tokens per SQL object / per question: measured means when the usage log has them."""
    m = cal.get("ai_tokens") or {}
    basis = []
    conv, rev = m.get("ai_convert"), m.get("validate_review")
    if conv:
        obj_in = conv["in"] + (rev["in"] if rev else 0)
        obj_out = conv["out"] + (rev["out"] if rev else 0)
        basis.append({"name": "Tokens per SQL object (convert" + (" + review" if rev else "") + ")",
                      "value": f"{obj_in:,} in / {obj_out:,} out", "source": "measured",
                      "note": f"mean of {conv['calls']} conversion call(s) in wf_ai_usage_log"})
    else:
        obj_in, obj_out = inp["tokens_in_per_object"], inp["tokens_out_per_object"]
        basis.append({"name": "Tokens per SQL object (convert + review)", "value": f"{int(obj_in):,} in / {int(obj_out):,} out",
                      "source": "assumed", "note": "no conversion calls metered yet"})
    chat = m.get("genie_chat") or m.get("finops_chat")
    if chat:
        q_in, q_out = chat["in"], chat["out"]
        basis.append({"name": "Tokens per chat question", "value": f"{q_in:,} in / {q_out:,} out", "source": "measured",
                      "note": f"mean of {chat['calls']} chat call(s) in wf_ai_usage_log"})
    else:
        q_in, q_out = inp["tokens_in_per_question"], inp["tokens_out_per_question"]
        basis.append({"name": "Tokens per chat question", "value": f"{int(q_in):,} in / {int(q_out):,} out",
                      "source": "assumed", "note": "no chat calls metered yet"})
    return {"obj_in": obj_in, "obj_out": obj_out, "q_in": q_in, "q_out": q_out}, basis


def roi(inp: dict, expected: dict) -> dict:
    rate = inp["hourly_rate"]
    manual_h = inp["tables"] * inp["manual_hours_per_table"] + inp["sql_objects"] * inp["manual_hours_per_object"]
    studio_h = inp["tables"] * inp["studio_hours_per_table"] + inp["sql_objects"] * inp["studio_hours_per_object"]
    # Same platform compute either way (conservative: manual reruns are not added).
    manual = manual_h * rate + expected["compute_cost"]
    studio = studio_h * rate + expected["compute_cost"] + expected["ai_cost"]
    saved = manual - studio
    return {"manual_hours": round(manual_h, 1), "studio_hours": round(studio_h, 1),
            "manual_cost": round(manual, 2), "studio_cost": round(studio, 2),
            "savings": round(saved, 2), "savings_pct": round(100 * saved / manual, 1) if manual else 0.0,
            "hours_saved": round(manual_h - studio_h, 1),
            "note": "Estimate from the editable effort assumptions shown; compute is assumed equal for both approaches."}


def estimate_workload(src: dict | None, cal: dict, assumptions: dict | None) -> dict:
    inp = clean_estimator_inputs(src)
    a = clean_assumptions(assumptions or src)
    tok, tok_basis = _tokens(inp, cal)
    bands = {b: _band(inp, cal, a, b, tok) for b in _BANDS}
    th = cal["table_hours"]
    src_p = SOURCE_PROFILES[inp["source"]]
    hist = "measured" if cal.get("measured") else "assumed"
    basis = [
        {"name": "Per-table run overhead (full load)", "source": hist,
         "value": f"{th['full']['expected'] * 60:.1f} min (low {th['full']['low'] * 60:.1f} / high {th['full']['high'] * 60:.1f})",
         "note": (f"sum of each stage's mean (p25 / p75) duration across {cal['successful_runs']} successful runs in wf_run_history"
                  if cal.get("measured") else "no successful runs in wf_run_history yet")},
        {"name": "Throughput", "source": "assumed",
         "value": f"{inp['gb_per_hour']:g} GB/hour × {src_p['factor']:g} ({src_p['label']})",
         "note": "run history records rows, not bytes, so GB/hour is an assumption; low uses 1.5×, high 0.5×"},
        {"name": "Failed-run overhead", "source": "measured" if cal.get("successful_runs") else "assumed",
         "value": f"{100 * (cal.get('failed_share') or 0):.1f}% of compute",
         "note": "share of run time spent on failed runs; low ignores it, high doubles it"},
        {"name": "DBU rate", "source": "assumed",
         "value": f"{a['dbus_per_hour']:g} DBU/hour × ${a['dbu_price']:g}/DBU", "note": "same assumption as the cost estimate above"},
        {"name": "AI price", "source": "assumed",
         "value": f"${a['ai_in_price']:g} / ${a['ai_out_price']:g} per 1M input / output tokens", "note": "set to your contract price"},
        *tok_basis,
    ]
    if inp["load_type"] == "incremental":
        basis.insert(1, {"name": "Incremental runs", "source": "measured" if cal.get("incremental_measured") else "assumed",
                         "value": f"{inp['incremental_runs']} runs × {inp['change_pct']:g}% of volume, "
                                  f"{th['incremental']['expected'] * 60:.1f} min overhead each",
                         "note": "after one initial full load" + ("" if cal.get("incremental_measured")
                                                                   else "; overhead reuses the full-load stage durations")})
    if cal.get("rows_per_hour"):
        basis.append({"name": "Observed extract rate", "source": "measured", "value": f"{cal['rows_per_hour']:,} rows/hour",
                      "note": "informational: history tables are small, so this mostly reflects per-run overhead"})
    scen = []
    ratio = inp["sql_objects"] / inp["tables"] if inp["tables"] else 0
    for t, gb in SCENARIOS:
        si = dict(inp, tables=t, total_gb=gb, sql_objects=int(round(t * ratio)))
        b = {k: _band(si, cal, a, k, tok) for k in ("low", "expected", "high")}
        scen.append({"tables": t, "total_gb": gb, "sql_objects": si["sql_objects"], "low": b["low"]["total_cost"],
                     "expected": b["expected"]["total_cost"], "high": b["high"]["total_cost"],
                     "compute_hours": b["expected"]["compute_hours"], "elapsed_hours": b["expected"]["elapsed_hours"],
                     "roi_savings": roi(si, b["expected"])["savings"]})
    return {"kind": "estimate", "inputs": inp, "assumptions": a, "range": bands, "basis": basis,
            "roi": roi(inp, bands["expected"]), "scenarios": scen,
            "calibrated_from_history": bool(cal.get("measured")),
            "sources": [{"key": k, "label": v["label"], "factor": v["factor"]} for k, v in SOURCE_PROFILES.items()]}


# ── Display / export ──────────────────────────────────────────────────────────

def fmt_duration(seconds) -> str:
    """3065 -> '51m 5s', 21456 -> '5h 57m', 0 -> '0s' (same format as the page)."""
    s = int(round(_f(seconds)))
    h, rem = divmod(s, 3600)
    m, sec = divmod(rem, 60)
    if h:
        return f"{h}h {m}m"
    if m:
        return f"{m}m {sec}s"
    return f"{sec}s"


def summary_to_xlsx(s: dict) -> bytes:
    """Excel workbook of a FinOps summary: Summary, Tables (all), Stages, Daily spend."""
    import io
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill
    from openpyxl.utils import get_column_letter

    est = s.get("mode") == "estimate"
    t = s.get("totals") or {}
    wb = Workbook()
    head_font, head_fill = Font(bold=True, color="FFFFFF"), PatternFill("solid", fgColor="1F4E78")

    def sheet(ws, header, rows, money_cols=()):
        ws.append(header)
        for c in ws[1]:
            c.font, c.fill = head_font, head_fill
        for r in rows:
            ws.append(r)
        for i, h in enumerate(header, 1):
            width = max([len(str(h))] + [len(str(r[i - 1])) for r in rows if i - 1 < len(r) and r[i - 1] is not None])
            ws.column_dimensions[get_column_letter(i)].width = min(60, width + 2)
            if h in money_cols:
                for cell in ws.iter_cols(min_col=i, max_col=i, min_row=2):
                    for c in cell:
                        c.number_format = '"$"#,##0.00'
        ws.freeze_panes = "A2"

    ws = wb.active
    ws.title = "Summary"
    secs = t.get("total_time_sec")
    ai = s.get("ai") or {}
    f = s.get("forecast") or {}
    rows = [
        ["Period", s.get("period_label") or ""],
        ["Cost basis", "Estimate (run time x DBU assumptions)" if est else "Actual (system.billing list price)"],
        ["Source", s.get("source") or ""],
        ["Generated (UTC)", s.get("generated_at") or ""],
        ["Migration spend (USD)", t.get("cost")],
        ["DBUs", t.get("dbus")],
        ["Batch time (wall-clock, parallel jobs)",
         fmt_duration(t["batch_time_sec"]) if t.get("batch_time_sec") else "n/a"],
        ["Batches", t.get("batches")],
        ["Peak tables in parallel", t.get("peak_parallel")],
        ["Total job time (sum of all stage runs)", fmt_duration(secs) if secs is not None else "n/a"],
        ["Total job time (hours)", t.get("compute_hours")],
        ["Stage runs", t.get("runs")],
        ["Data size (GB)", t.get("data_gb")],
        ["Data size basis", ((s.get("volume") or {}).get("size_source") or "")
         + (f" · {s['volume']['size_note']}" if (s.get("volume") or {}).get("size_note") else "")],
        ["Throughput (GB/hour of batch time)", t.get("gb_per_hour")],
        ["Tables migrated", t.get("tables")],
        ["Cost per table (USD)", t.get("cost_per_table")],
        ["Rows migrated", t.get("rows")],
        ["Columns migrated", t.get("columns")],
        ["Failed runs", t.get("failed_runs")],
        ["Spent on failed runs (USD)", t.get("failed_cost")],
        ["Next 30 days forecast (USD)", f.get("next_30d")],
        ["AI features (USD)", ai.get("cost")],
    ]
    if est and s.get("assumptions"):
        a = s["assumptions"]
        rows += [["DBU price (USD)", a.get("dbu_price")], ["DBUs per hour", a.get("dbus_per_hour")]]
    sheet(ws, ["Metric", "Value"], rows)

    tables = s.get("by_table_all") or s.get("by_table") or []
    total_cost = t.get("cost") or 0
    if est:
        hdr = ["Table", "Runs", "Failed runs", "Job time", "Hours", "Size (GB)", "Rows", "Columns",
               "Cost (USD, est.)", "Share %"]
        trows = [[x.get("name"), x.get("runs"), x.get("failed_runs"), fmt_duration((x.get("hours") or 0) * 3600),
                  x.get("hours"), x.get("gb"), x.get("rows"), x.get("columns"), x.get("cost"),
                  round(100 * (x.get("cost") or 0) / total_cost, 1) if total_cost else 0] for x in tables]
        trows.append(["Total", t.get("runs"), t.get("failed_runs"), fmt_duration(secs or 0), t.get("compute_hours"),
                      t.get("data_gb"), t.get("rows"), t.get("columns"), t.get("cost"), 100])
    else:
        hdr = ["Table", "DBUs", "Size (GB)", "Rows", "Columns", "Cost (USD, actual)", "Share %"]
        trows = [[x.get("name"), x.get("dbus"), x.get("gb"), x.get("rows"), x.get("columns"), x.get("cost"),
                  round(100 * (x.get("cost") or 0) / total_cost, 1) if total_cost else 0] for x in tables]
        trows.append(["Total", t.get("dbus"), t.get("data_gb"), t.get("rows"), t.get("columns"), t.get("cost"), 100])
    sheet(wb.create_sheet("Tables"), hdr, trows, money_cols={"Cost (USD, est.)", "Cost (USD, actual)"})

    cats = s.get("by_category") or []
    if est:
        sheet(wb.create_sheet("Stages"), ["Stage", "Runs", "Time", "Hours", "Cost (USD)"],
              [[x.get("name"), x.get("runs"), fmt_duration((x.get("hours") or 0) * 3600), x.get("hours"), x.get("cost")]
               for x in cats], money_cols={"Cost (USD)"})
    else:
        sheet(wb.create_sheet("Products"), ["Product", "DBUs", "Cost (USD)"],
              [[x.get("name"), x.get("dbus"), x.get("cost")] for x in cats], money_cols={"Cost (USD)"})
    sheet(wb.create_sheet("Daily spend"), ["Date", "Cost (USD)"],
          [[x.get("date"), x.get("cost")] for x in s.get("by_day") or []], money_cols={"Cost (USD)"})

    buf = io.BytesIO()
    wins = s.get("batch_windows") or []
    if wins:
        tzl = wins[0].get("tz") or "UTC"
        sheet(wb.create_sheet("Batches"),
              ["Batch", f"Start ({tzl})", f"End ({tzl})", "Batch time", "Tables", "Peak parallel",
               "Stage runs", "Total job time"],
              [[w.get("name"), w.get("start_local"), w.get("end_local"), fmt_duration(w.get("elapsed_sec") or 0),
                w.get("tables"), w.get("peak_parallel"), w.get("runs"), fmt_duration(w.get("job_time_sec") or 0)]
               for w in sorted(wins, key=lambda x: x["start"])])
    wb.save(buf)
    return buf.getvalue()


# ---------------------------------------------------------------------------
# Batch (wall-clock) time and data size
# ---------------------------------------------------------------------------
def run_windows_sql(catalog: str, schema: str, period) -> str:
    """Start/end (epoch seconds) of every stage run in the period, for wall-clock time."""
    _check_ident(catalog, schema)
    cond = _ts_filter("started_at", period)
    return (f"SELECT full_table, CAST(unix_timestamp(started_at) AS BIGINT) AS s, "
            f"CAST(unix_timestamp(completed_at) AS BIGINT) AS e, duration_sec AS secs "
            f"FROM `{catalog}`.`{schema}`.`wf_run_history` WHERE started_at IS NOT NULL"
            + (f" AND {cond}" if cond else "") + " LIMIT 100000")


BATCH_GAP_SEC = 15 * 60       # runs starting within 15 min of the previous batch's end join it


def _tzinfo(tz: str | None):
    try:
        from zoneinfo import ZoneInfo
        return ZoneInfo(tz) if tz else _dt.timezone.utc
    except Exception:
        return _dt.timezone.utc


def name_batches(windows: list[dict], tz: str | None = None) -> list[dict]:
    """Give each window an id ("start-end") and a per-day name in the viewer's timezone,
    e.g. "28 Dec 2026 · Batch 2 (14:05–14:43)"."""
    zi = _tzinfo(tz)
    per_day: dict = {}
    for w in sorted(windows, key=lambda x: x["start"]):
        a = _dt.datetime.fromtimestamp(w["start"], zi)
        b = _dt.datetime.fromtimestamp(w["end"], zi)
        day = a.strftime("%d %b %Y")
        per_day[day] = per_day.get(day, 0) + 1
        w["id"] = f"{w['start']}-{w['end']}"
        w["date"] = a.date().isoformat()
        w["start_local"] = a.strftime("%Y-%m-%d %H:%M")
        w["end_local"] = b.strftime("%Y-%m-%d %H:%M")
        w["name"] = f"{day} · Batch {per_day[day]} ({a.strftime('%H:%M')}–{b.strftime('%H:%M')})"
        w["tz"] = tz or "UTC"
    return windows


def batch_windows(rows: list[dict] | None, gap_sec: int = BATCH_GAP_SEC) -> dict:
    """Merge overlapping run windows: tables run in parallel, so elapsed time is
    the union of the windows, not their sum. Returns elapsed seconds, number of
    batches (separate windows), peak concurrency and tables per batch."""
    iv = []
    for r in rows or []:
        s = _i(r.get("s"))
        if not s:
            continue
        e = _i(r.get("e"))
        if e < s:
            e = 0
        if not e:
            e = s + _i(r.get("secs"))
        if e <= s:
            continue
        iv.append((s, e, r.get("full_table") or ""))
    iv = list(set(iv))          # stage rows of one pipeline run share the same window -- count it once
    if not iv:
        return {"elapsed_sec": None, "batches": 0, "peak_parallel": 0, "windows": []}
    iv.sort()
    windows = []
    for s, e, t in iv:
        if windows and s <= windows[-1]["end"] + gap_sec:
            w = windows[-1]
            w["end"] = max(w["end"], e)
        else:
            w = {"start": s, "end": e, "tables": set()}
            windows.append(w)
        if t:
            w["tables"].add(t)
    peak = max(_peak(iv, w) for w in windows)
    out = []
    for w in windows:
        busy = [(a, b) for a, b, _ in iv if w["start"] <= a <= w["end"]]
        out.append({"start": w["start"], "end": w["end"], "elapsed_sec": w["end"] - w["start"],
                    "tables": len(w["tables"]), "runs": len(busy),
                    "job_time_sec": sum(b - a for a, b in busy), "peak_parallel": _peak(iv, w)})
    return {"elapsed_sec": sum(w["elapsed_sec"] for w in out), "batches": len(out),
            "peak_parallel": peak, "windows": out}


def _peak(iv, w) -> int:
    """Most tables running at the same instant inside window ``w`` (sweep over per-table spans)."""
    spans: dict = {}
    for s, e, t in iv:
        if not (w["start"] <= s <= w["end"]):
            continue
        k = t or (s, e)
        a, b = spans.get(k, (s, e))
        spans[k] = (min(a, s), max(b, e))
    ev = sorted([(a, 1) for a, _ in spans.values()] + [(b, -1) for _, b in spans.values()])
    cur = peak = 0
    for _, d in ev:
        cur += d
        peak = max(peak, cur)
    return peak


def attach_batch(s: dict, rows: list[dict] | None, tz: str | None = None) -> dict:
    b = batch_windows(rows)
    name_batches(b["windows"], tz)
    t = s["totals"]
    t["batch_time_sec"] = b["elapsed_sec"]
    t["batches"] = b["batches"]
    t["peak_parallel"] = b["peak_parallel"]
    s["batch_windows"] = b["windows"][-100:]
    gb = t.get("data_gb")
    if gb and b["elapsed_sec"]:
        t["gb_per_hour"] = round(gb / (b["elapsed_sec"] / 3600.0), 1)
    return s


def target_jobs_sql(catalog: str, schema: str) -> str:
    """One row per migrated table with its target_config (to locate the Silver table)."""
    _check_ident(catalog, schema)
    return (f"SELECT full_table, MAX(table_name) AS table_name, MAX(target_config) AS target_config "
            f"FROM `{catalog}`.`{schema}`.`wf_job_metadata` "
            f"WHERE target_config IS NOT NULL AND target_config <> '' GROUP BY 1")


def silver_candidates(table_name: str, target_config, default_mapping: dict | None = None) -> list[str]:
    """Silver table names to try (first that exists wins), as the pipelines publish them."""
    try:
        tc = json.loads(target_config) if isinstance(target_config, str) else (target_config or {})
    except ValueError:
        tc = {}
    lm = tc.get("layer_mapping") or default_mapping or {}
    g = lambda layer, k: ((lm.get(layer) or {}).get(k) or "")
    b_cat = tc.get("bronze_catalog") or g("bronze", "catalog")
    s_cat = tc.get("silver_catalog") or g("silver", "catalog")
    sch = tc.get("target_schema") or g("bronze", "schema") or g("landing", "schema")
    s_sch = g("silver", "schema") or sch
    t = (table_name or "").strip()
    if not t or not sch or not (b_cat or s_cat):
        return []
    tl = t.lower()
    out = []
    if s_cat and s_cat != b_cat:
        out += [f"{s_cat}.{s_sch}.{tl}", f"{s_cat}.{sch}.{tl}", f"{s_cat}.{sch}.silver_{t}"]
    if b_cat:
        out += [f"{b_cat}.{sch}.silver_{tl}", f"{b_cat}.{sch}.silver_{t}"]
    seen, res = set(), []
    for x in out:
        if x not in seen and re.fullmatch(r"[\w-]+\.[\w-]+\.[\w-]+", x):
            seen.add(x)
            res.append(x)
    return res


def target_scope(target_config, default_mapping: dict | None = None) -> tuple[set, set]:
    """(catalogs, schemas) a job writes its Bronze/Silver tables to, lower-case; empty when unknown.
    Used so a same-named table elsewhere in the metastore isn't taken for the migrated one."""
    try:
        tc = json.loads(target_config) if isinstance(target_config, str) else (target_config or {})
    except ValueError:
        tc = {}
    lm = tc.get("layer_mapping") or default_mapping or {}
    g = lambda layer, k: ((lm.get(layer) or {}).get(k) or "")
    cats = {tc.get("bronze_catalog"), tc.get("silver_catalog"), g("bronze", "catalog"), g("silver", "catalog")}
    schs = {tc.get("target_schema"), g("bronze", "schema"), g("silver", "schema"), g("landing", "schema")}
    return ({str(c).lower() for c in cats if c}, {str(x).lower() for x in schs if x})


def in_scope(fqn: str, scope: tuple[set, set]) -> bool:
    cats, schs = scope
    if not cats and not schs:
        return True                                   # no target info: name match is all we have
    parts = fqn.lower().split(".")
    return len(parts) == 3 and (not cats or parts[0] in cats) and (not schs or parts[1] in schs)


def attach_size(s: dict, sizes: dict, note: str = "", layer: str = "Silver", layers: dict | None = None) -> dict:
    """``sizes``: full_table -> bytes (Delta size). ``layers``: full_table -> "silver" | "bronze" | "other"."""
    t = s["totals"]
    layers = layers or {}
    tot = sum(v for v in sizes.values() if v)
    t["data_gb"] = round(tot / 1024 ** 3, 2) if sizes else None
    t["size_tables"] = len([v for v in sizes.values() if v])
    by_layer: dict = {}
    for k, v in sizes.items():
        if v:
            lyr = layers.get(k) or layer.lower()
            b = by_layer.setdefault(lyr, [0, 0])
            b[0] += v
            b[1] += 1
    t["size_by_layer"] = {k: {"gb": round(v[0] / 1024 ** 3, 2), "tables": v[1]} for k, v in by_layer.items()}
    low = {_tkey(k): v for k, v in sizes.items()}
    lowl = {_tkey(k): v for k, v in layers.items()}
    for x in (s.get("by_table") or []) + (s.get("by_table_all") or []):
        v = low.get(_tkey(x.get("name")))
        x["gb"] = round(v / 1024 ** 3, 2) if v else None
        x["size_layer"] = lowl.get(_tkey(x.get("name")))
    t["size_layer"] = layer
    s.setdefault("volume", {})["size_source"] = f"{layer} Delta table size (compressed)"
    if note:
        s["volume"]["size_note"] = note
    return s
