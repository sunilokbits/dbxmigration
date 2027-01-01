"""Cost Optimisation — six read-only FinOps agents for the Databricks workspace.

  1. Cost Monitor          spending anomalies (robust z-score vs trailing baseline,
                           per-workload spikes, new spenders)
  2. Resource Optimizer    idle / oversized / never-terminating clusters and
                           SQL warehouses, with estimated monthly savings
  3. Forecast Agent        month-end and next-month DBU / cost (trend + weekday
                           seasonality, 80% interval)
  4. RCA Agent             why cost moved: last 7 days vs prior 7 days broken
                           down by product, workload and SKU, volume vs price
  5. Recommendation Agent  every finding merged and ranked by savings ÷ effort
  6. Reporting Agent       executive cost report (AI-written, deterministic
                           fallback)

Everything is read-only: agents read system.billing / system.compute and the
Clusters / SQL Warehouses APIs and only *recommend*; nothing is changed.
"""

from __future__ import annotations

import datetime as _dt
import math
import re
from collections import defaultdict
from statistics import median

WINDOW_DAYS = 60
MAX_HISTORY_DAYS = 400      # system.billing keeps ~365 days


# ── SQL ─────────────────────────────────────────────────────────────────────
def _ws_filter(workspace_id: str) -> str:
    return f"u.workspace_id = '{workspace_id}' AND " if re.match(r"^\d+$", workspace_id or "") else ""


BILLING_SOURCES = [
    # (usage table, priced from list_prices?) — tried in order; the *_by_principal views are what
    # non-admin principals can usually read (same columns, only usage they are allowed to see).
    ("system.billing.usage", True),
    ("system.billing_by_principal.usage", True),
    ("system.billing_by_principal.usage", False),
]
NODE_TIMELINE_TABLES = ["system.compute.node_timeline", "system.compute_by_principal.node_timeline"]
_TABLE = re.compile(r"^system\.[a-z_]+\.[a-z_]+$")


def billing_sql(workspace_id: str, days: int = WINDOW_DAYS, minimal: bool = False,
                table: str = "system.billing.usage", priced: bool = True, dbu_price: float = 0.45) -> str:
    """Workspace usage per day × product × SKU × workload.

    ``priced``: cost from system.billing.list_prices; otherwise DBUs × ``dbu_price`` (an estimate)."""
    if not _TABLE.match(table):
        raise ValueError("invalid billing table")
    days = max(14, min(int(days), MAX_HISTORY_DAYS))
    price = max(0.01, min(float(dbu_price), 100.0))
    name = "CAST(NULL AS STRING)" if minimal else "MAX(COALESCE(u.usage_metadata.job_name, u.usage_metadata.endpoint_name))"
    ep = "" if minimal else "WHEN u.usage_metadata.endpoint_name IS NOT NULL THEN 'serving' "
    ep_id = "" if minimal else "u.usage_metadata.endpoint_name, "
    # Without list prices only DBUs can be costed (× price per DBU); GB, hours, tokens… are left out
    # rather than multiplied by a DBU price.
    cost = ("SUM(u.usage_quantity * COALESCE(p.pricing.effective_list.default, p.pricing.default))" if priced
            else f"SUM(CASE WHEN u.usage_unit = 'DBU' THEN u.usage_quantity ELSE 0 END) * {price}")
    join = ("""
LEFT JOIN system.billing.list_prices p
  ON p.sku_name = u.sku_name AND p.usage_unit = u.usage_unit
 AND u.usage_start_time >= p.price_start_time
 AND (p.price_end_time IS NULL OR u.usage_start_time < p.price_end_time)""" if priced else "")
    return f"""SELECT CAST(u.usage_date AS STRING) AS d,
       u.billing_origin_product AS product,
       u.sku_name AS sku,
       CASE WHEN u.usage_metadata.job_id IS NOT NULL THEN 'job'
            WHEN u.usage_metadata.dlt_pipeline_id IS NOT NULL THEN 'pipeline'
            WHEN u.usage_metadata.warehouse_id IS NOT NULL THEN 'warehouse'
            WHEN u.usage_metadata.cluster_id IS NOT NULL THEN 'cluster'
            {ep}ELSE 'other' END AS wtype,
       COALESCE(u.usage_metadata.job_id, u.usage_metadata.dlt_pipeline_id, u.usage_metadata.warehouse_id,
                u.usage_metadata.cluster_id, {ep_id}u.billing_origin_product) AS wid,
       {name} AS wname,
       u.usage_metadata.cluster_id AS cluster_id,
       SUM(CASE WHEN u.usage_unit = 'DBU' THEN u.usage_quantity ELSE 0 END) AS dbus,
       {cost} AS cost
FROM {table} u{join}
WHERE {_ws_filter(workspace_id)}u.usage_date >= date_sub(current_date(), {days})
GROUP BY 1, 2, 3, 4, 5, 7""" + ("" if priced else "\nHAVING SUM(CASE WHEN u.usage_unit = 'DBU' THEN u.usage_quantity ELSE 0 END) > 0")


def activity_sql(workspace_id: str, table: str = "system.billing.usage", priced: bool = True,
                 dbu_price: float = 0.45, days: int = 7) -> str:
    """Hours per day each warehouse / serving endpoint / app was billing, over the last ``days`` complete days."""
    if not _TABLE.match(table):
        raise ValueError("invalid billing table")
    price = max(0.01, min(float(dbu_price), 100.0))
    cost = ("SUM(u.usage_quantity * COALESCE(p.pricing.effective_list.default, p.pricing.default))" if priced
            else f"SUM(CASE WHEN u.usage_unit = 'DBU' THEN u.usage_quantity ELSE 0 END) * {price}")
    join = ("""
LEFT JOIN system.billing.list_prices p
  ON p.sku_name = u.sku_name AND p.usage_unit = u.usage_unit
 AND u.usage_start_time >= p.price_start_time
 AND (p.price_end_time IS NULL OR u.usage_start_time < p.price_end_time)""" if priced else "")
    d = max(3, min(int(days), 14))
    return f"""SELECT CASE WHEN u.usage_metadata.warehouse_id IS NOT NULL THEN 'warehouse'
            WHEN u.usage_metadata.endpoint_name IS NOT NULL THEN 'serving'
            ELSE 'app' END AS rtype,
       COALESCE(u.usage_metadata.warehouse_id, u.usage_metadata.endpoint_name, u.usage_metadata.app_name) AS rid,
       MAX(u.billing_origin_product) AS product,
       COUNT(DISTINCT date_trunc('HOUR', u.usage_start_time)) AS hours,
       COUNT(DISTINCT u.usage_date) AS days,
       {cost} AS cost
FROM {table} u{join}
WHERE {_ws_filter(workspace_id)}u.usage_date BETWEEN date_sub(current_date(), {d}) AND date_sub(current_date(), 1)
  AND u.usage_unit = 'DBU'
  AND COALESCE(u.usage_metadata.warehouse_id, u.usage_metadata.endpoint_name, u.usage_metadata.app_name) IS NOT NULL
GROUP BY 1, 2"""


def unpriced_units_sql(workspace_id: str, table: str, days: int = 30) -> str:
    """Non-DBU usage (GB of networking, etc.) that cannot be costed without list prices."""
    if not _TABLE.match(table):
        raise ValueError("invalid billing table")
    return f"""SELECT u.billing_origin_product AS product, u.usage_unit AS unit, SUM(u.usage_quantity) AS qty
FROM {table} u
WHERE {_ws_filter(workspace_id)}u.usage_date >= date_sub(current_date(), {int(days)}) AND u.usage_unit <> 'DBU'
GROUP BY 1, 2"""


def utilization_sql(table: str = "system.compute.node_timeline") -> str:
    if not _TABLE.match(table):
        raise ValueError("invalid node timeline table")
    return f"""SELECT cluster_id,
       AVG(cpu_user_percent + cpu_system_percent) AS cpu,
       AVG(mem_used_percent) AS mem,
       COUNT(*) AS samples
FROM {table}
WHERE start_time >= current_timestamp() - INTERVAL 7 DAYS
GROUP BY cluster_id"""


UTILIZATION_SQL = """SELECT cluster_id,
       AVG(cpu_user_percent + cpu_system_percent) AS cpu,
       AVG(mem_used_percent) AS mem,
       COUNT(*) AS samples
FROM system.compute.node_timeline
WHERE start_time >= current_timestamp() - INTERVAL 7 DAYS
GROUP BY cluster_id"""


# ── helpers ─────────────────────────────────────────────────────────────────
def _f(v) -> float:
    try:
        return float(v or 0)
    except (TypeError, ValueError):
        return 0.0


def _d(s) -> _dt.date:
    return _dt.date.fromisoformat(str(s)[:10])


def _r(x, n=2):
    return round(x, n) if x is not None else None


def robust_z(x: float, xs: list[float]) -> float:
    if len(xs) < 5:
        return 0.0
    m = median(xs)
    mad = median([abs(v - m) for v in xs]) * 1.4826
    return (x - m) / (mad if mad > 0 else max(m * 0.15, 0.5))


def daily(rows: list[dict], today: _dt.date, key: str = "cost") -> dict:
    """{iso date: value} for complete days (today excluded), gaps filled with 0."""
    by = defaultdict(float)
    for r in rows:
        if r.get("d"):
            by[str(r["d"])[:10]] += _f(r.get(key))
    if not by:
        return {}
    start = min(_d(k) for k in by)
    out, d = {}, start
    while d < today:
        out[d.isoformat()] = round(by.get(d.isoformat(), 0.0), 4)
        d += _dt.timedelta(days=1)
    return out


def label(r: dict) -> str:
    t, n, i = r.get("wtype") or "other", r.get("wname"), r.get("wid") or ""
    pretty = {"job": "Job", "pipeline": "Pipeline", "warehouse": "SQL warehouse", "cluster": "Cluster",
              "serving": "Serving endpoint", "other": ""}[t] if t in ("job", "pipeline", "warehouse", "cluster",
                                                                         "serving", "other") else t
    if t == "other":
        return str(i).replace("_", " ").title()
    return f"{pretty} · {n}" if n else f"{pretty} {i}"


def _window(rows, start: _dt.date, end: _dt.date) -> list[dict]:
    s, e = start.isoformat(), end.isoformat()
    return [r for r in rows if r.get("d") and s <= str(r["d"])[:10] <= e]


def _sum(rows, key="cost") -> float:
    return sum(_f(r.get(key)) for r in rows)


def _group(rows, fn) -> dict:
    g = defaultdict(lambda: {"cost": 0.0, "dbus": 0.0})
    for r in rows:
        k = fn(r)
        g[k]["cost"] += _f(r.get("cost"))
        g[k]["dbus"] += _f(r.get("dbus"))
    return g


def period_summary(rows: list[dict], start: _dt.date, end: _dt.date, today: _dt.date, label_: str = "") -> dict:
    """Spend in the selected period, and where it went (product / workload / SKU / day)."""
    end = min(end, today)
    cur = _window(rows, start, end)
    cost, dbus = _sum(cur), _sum(cur, "dbus")
    days = max(1, (end - start).days + 1)
    names = {(r.get("wtype"), r.get("wid")): label(r) for r in rows}

    def top(fn, namer=lambda k: k, n=12):
        g = _group(cur, fn)
        out = [{"name": namer(k), "cost": _r(v["cost"]), "dbus": _r(v["dbus"], 1),
                "share": _r(100 * v["cost"] / cost, 1) if cost else None} for k, v in g.items() if v["cost"] >= 0.005]
        return sorted(out, key=lambda x: -x["cost"])[:n]

    by_day = defaultdict(float)
    for r in cur:
        by_day[str(r["d"])[:10]] += _f(r.get("cost"))
    series, d = [], start
    while d <= end:
        series.append({"date": d.isoformat(), "cost": _r(by_day.get(d.isoformat(), 0.0))})
        d += _dt.timedelta(days=1)
    return {"label": label_ or f"{start.isoformat()} to {end.isoformat()}", "start": start.isoformat(),
            "end": end.isoformat(), "days": days, "cost": _r(cost), "dbus": _r(dbus, 1),
            "per_day": _r(cost / days), "includes_today": end >= today,
            "by_product": top(lambda r: r.get("product") or "OTHER"),
            "by_workload": top(lambda r: (r.get("wtype"), r.get("wid")), lambda k: names.get(k, str(k))),
            "by_sku": top(lambda r: r.get("sku") or ""), "daily": series}


# ── 1. Cost Monitor ─────────────────────────────────────────────────────────
def cost_monitor(rows: list[dict], today: _dt.date) -> dict:
    s = daily(rows, today)
    days = sorted(s)
    vals = [s[d] for d in days]
    typical = median(vals[-28:]) if vals else 0.0
    min_delta = max(1.0, 0.25 * typical)
    series, anomalies = [], []
    for i, d in enumerate(days):
        base = vals[max(0, i - 14):i]
        exp = median(base) if len(base) >= 5 else None
        z = robust_z(vals[i], base) if exp is not None else 0.0
        mad = median([abs(v - exp) for v in base]) * 1.4826 if exp is not None else 0
        upper = exp + 3 * (mad if mad > 0 else max(exp * 0.15, 0.5)) if exp is not None else None
        point = {"date": d, "cost": _r(vals[i]), "expected": _r(exp), "upper": _r(upper)}
        if exp is not None and z >= 3 and vals[i] - exp >= min_delta and vals[i] >= exp * 1.3:
            point["anomaly"] = True
            if i >= len(days) - 14:
                anomalies.append({"date": d, "cost": _r(vals[i]), "expected": _r(exp), "z": _r(z, 1),
                                  "excess": _r(vals[i] - exp),
                                  "pct": _r(100 * (vals[i] - exp) / exp, 0) if exp else None})
        series.append(point)

    # per-workload: last 3 complete days vs the 14 before them
    spikes, new = [], []
    if days:
        end = today - _dt.timedelta(days=1)
        recent = _group(_window(rows, end - _dt.timedelta(days=2), end), lambda r: (r.get("wtype"), r.get("wid")))
        base = _group(_window(rows, end - _dt.timedelta(days=16), end - _dt.timedelta(days=3)),
                      lambda r: (r.get("wtype"), r.get("wid")))
        names = {(r.get("wtype"), r.get("wid")): label(r) for r in rows}
        for k, v in recent.items():
            rd = v["cost"] / 3
            bd = base.get(k, {"cost": 0.0})["cost"] / 14
            if bd <= 0.01 and v["cost"] >= min_delta:
                new.append({"name": names.get(k, str(k)), "type": k[0], "recent_daily": _r(rd), "cost_3d": _r(v["cost"])})
            elif bd > 0 and rd >= 2 * bd and (rd - bd) * 3 >= min_delta:
                spikes.append({"name": names.get(k, str(k)), "type": k[0], "recent_daily": _r(rd),
                               "baseline_daily": _r(bd), "ratio": _r(rd / bd, 1)})
        spikes.sort(key=lambda x: -(x["recent_daily"] - x["baseline_daily"]))
        new.sort(key=lambda x: -x["cost_3d"])
    n = len(anomalies) + len(spikes[:5]) + len(new[:5])
    status = "alert" if anomalies else "warn" if (spikes or new) else "ok"
    worst = max(anomalies, key=lambda a: a["excess"]) if anomalies else None
    headline = (f"{len(anomalies)} anomalous day(s) in the last 2 weeks — worst {worst['date']} "
                f"(${worst['cost']:,.2f} vs ~${worst['expected']:,.2f} expected)"
                if anomalies else f"{len(spikes)} workload spike(s), {len(new)} new spender(s)" if n else
                "Spending is within its normal range")
    return {"id": "monitor", "status": status, "headline": headline, "anomalies": anomalies,
            "workload_spikes": spikes[:8], "new_spend": new[:8], "series": series[-45:],
            "typical_daily": _r(typical)}


# ── 2. Resource Optimizer ───────────────────────────────────────────────────
def _monthly(cost_30d, pct):
    return _r(cost_30d * pct) if cost_30d and pct else None


ALWAYS_ON_HOURS = 20          # billing in ≥ 20 of 24 hours a day counts as always on
BUSINESS_HOURS = 12           # savings assume the resource is really needed ~12 h/day


def resource_optimizer(clusters: list[dict], warehouses: list[dict], rows: list[dict], util: dict,
                       today: _dt.date, now_ms: int, activity: list[dict] | None = None,
                       wakers: dict | None = None, window_days: int = 7) -> dict:
    last30 = _window(rows, today - _dt.timedelta(days=30), today)
    by_cluster = _group([r for r in last30 if r.get("cluster_id")], lambda r: r["cluster_id"])
    by_wh = _group([r for r in last30 if r.get("wtype") == "warehouse"], lambda r: r.get("wid"))
    findings = []

    def add(kind, res, sev, issue, fix, cost, pct, evidence=""):
        findings.append({"resource_type": kind, "resource": res, "severity": sev, "issue": issue, "fix": fix,
                         "cost_30d": _r(cost) if cost else None, "savings_month": _monthly(cost, pct),
                         "evidence": evidence, "_pct": pct, "_cost": cost or 0.0})

    for c in clusters or []:
        src = (c.get("cluster_source") or "").upper()
        if src in ("JOB", "PIPELINE", "PIPELINE_MAINTENANCE", "SQL", "MODELS"):
            continue
        cid, name = c.get("cluster_id"), c.get("cluster_name") or c.get("cluster_id")
        cost = by_cluster.get(cid, {}).get("cost", 0.0)
        auto = c.get("autotermination_minutes")
        state = (c.get("state") or "").upper()
        if auto in (0, None):
            add("Cluster", name, "high", "No auto-termination — it runs until someone stops it",
                "Set auto-termination to 30 minutes (Compute → Edit → Terminate after 30 min of inactivity).",
                cost, 0.30)
        elif auto > 60:
            add("Cluster", name, "medium", f"Auto-termination is {auto} min",
                "Lower auto-termination to 20–30 minutes for interactive clusters.", cost, 0.15)
        last = c.get("last_activity_time") or c.get("last_state_loss_time") or 0
        if state == "RUNNING" and last and now_ms - last > 30 * 60 * 1000:
            idle_h = (now_ms - last) / 3_600_000
            add("Cluster", name, "high", f"Running but idle for {idle_h:.1f} h",
                "Terminate it now if nobody is using it; tighten auto-termination.", cost, 0.20,
                f"last activity {idle_h:.1f} h ago")
        u = util.get(cid) or {}
        if u.get("samples", 0) >= 10 and u.get("cpu") is not None and u["cpu"] < 20:
            add("Cluster", name, "high" if u["cpu"] < 10 else "medium",
                f"Oversized: average CPU {u['cpu']:.0f}%, memory {u.get('mem') or 0:.0f}% over 7 days",
                "Use a smaller node type or fewer workers, and enable autoscaling (min 1).", cost, 0.35,
                f"{u['samples']} utilisation samples")
        workers = c.get("num_workers") or 0
        if not c.get("autoscale") and workers >= 4:
            add("Cluster", name, "medium", f"Fixed size of {workers} workers, no autoscaling",
                f"Enable autoscaling (e.g. 1–{workers}) so idle workers are released.", cost, 0.20)
        m = re.match(r"(\d+)\.", c.get("spark_version") or "")
        if m and int(m.group(1)) < 13:
            add("Cluster", name, "low", f"Old runtime {c.get('spark_version')}",
                "Upgrade to a current LTS runtime with Photon for faster (cheaper) jobs.", cost, 0.10)

    for w in warehouses or []:
        wid, name = w.get("id"), w.get("name") or w.get("id")
        cost = by_wh.get(wid, {}).get("cost", 0.0)
        stop = w.get("auto_stop_mins")
        if stop == 0:
            add("SQL warehouse", name, "high", "Auto-stop is disabled",
                "Set auto-stop to 10 minutes (serverless: 5).", cost, 0.30)
        elif stop and stop > 15:
            add("SQL warehouse", name, "medium", f"Auto-stop is {stop} min",
                "Lower auto-stop to 10 minutes (serverless: 5).", cost, 0.15)
        if not w.get("enable_serverless_compute") and (w.get("warehouse_type") or "").upper() in ("PRO", "CLASSIC"):
            add("SQL warehouse", name, "low", f"{(w.get('warehouse_type') or '').title()} warehouse, not serverless",
                "Move to serverless: starts in seconds, so auto-stop can be aggressive.", cost, 0.10)
        if (w.get("max_num_clusters") or 1) > 2 and cost and cost < 50:
            add("SQL warehouse", name, "low", f"Scales to {w['max_num_clusters']} clusters for light usage",
                "Lower max clusters to 1–2 unless you see queueing.", cost, 0.05)

    wh_names = {w.get("id"): (w.get("name") or w.get("id")) for w in warehouses or []}
    always_on = 0
    for a in activity or []:
        days = int(a.get("days") or 0)
        hpd = (int(a.get("hours") or 0) / days) if days else 0
        if days < max(3, window_days - 2) or hpd < ALWAYS_ON_HOURS:
            continue
        always_on += 1
        cost30 = _f(a.get("cost")) * 30 / max(1, window_days)
        rid, kind = a.get("rid"), a.get("rtype")
        ev = f"billed in {hpd:.1f} of 24 hours a day, {days} of the last {window_days} days"
        if kind == "warehouse":
            w = (wakers or {}).get(rid)
            if w:
                ev += " · kept awake by: " + w
            add("SQL warehouse", wh_names.get(rid, rid), "high", f"Always on — running {hpd:.0f} h/day",
                "Something queries it around the clock, so auto-stop never kicks in. Find the source (see evidence: "
                "scheduled refreshes, dashboards, alerts, app polling), move it to a schedule or a smaller warehouse, "
                "and keep auto-stop at 5–10 min.", cost30, max(0.0, 1 - BUSINESS_HOURS / max(hpd, 1)), ev)
        elif kind == "serving":
            vs = "VECTOR" in str(a.get("product") or "").upper()
            add("Vector Search endpoint" if vs else "Serving endpoint", rid, "medium",
                f"Always on — {hpd:.0f} h/day" + (" (Vector Search endpoints do not auto-stop)" if vs else ""),
                ("Delete the endpoint when the index is not needed (it bills while it exists), or share one endpoint "
                 "across indexes." if vs else "Enable scale-to-zero so it stops billing when idle."),
                cost30, 0.0 if vs else 0.5, ev)
        else:
            add("Databricks App", rid, "low", f"Running {hpd:.0f} h/day",
                "Apps bill while running — stop it outside working hours if nobody uses it then.",
                cost30, max(0.0, 1 - BUSINESS_HOURS / max(hpd, 1)), ev)

    sev_rank = {"high": 0, "medium": 1, "low": 2}
    findings.sort(key=lambda f: (-(f["savings_month"] or 0), sev_rank[f["severity"]]))
    # several fixes on one resource overlap: combine as 1 - Π(1 - p) so savings never exceed its cost
    per = defaultdict(lambda: [0.0, 1.0])
    for f in findings:
        k = (f["resource_type"], f["resource"])
        per[k][0] = max(per[k][0], f.pop("_cost"))
        per[k][1] *= 1 - f.pop("_pct")
    total = sum(c * (1 - keep) for c, keep in per.values())
    hi = sum(1 for f in findings if f["severity"] == "high")
    return {"id": "optimizer", "status": "alert" if hi else "warn" if findings else "ok",
            "headline": (f"{len(findings)} optimisation(s) across clusters and warehouses — "
                         f"≈ ${total:,.2f}/month savings" if findings else "No idle or oversized compute found"),
            "findings": findings[:40], "savings_month": _r(total), "always_on": always_on,
            "scanned": {"clusters": len(clusters or []), "warehouses": len(warehouses or []),
                        "utilisation": bool(util), "activity": activity is not None}}


# ── 3. Forecast Agent ───────────────────────────────────────────────────────
def _ols(ys):
    """Robust line (Theil–Sen slope, median intercept) so one spike day doesn't bend the forecast.
    Returns (intercept, slope, residual sd from MAD)."""
    n = len(ys)
    if n < 2:
        return (ys[0] if ys else 0.0), 0.0, 0.0
    b = median([(ys[j] - ys[i]) / (j - i) for i in range(n) for j in range(i + 1, n)])
    a = median([y - b * x for x, y in enumerate(ys)])
    res = [y - (a + b * x) for x, y in enumerate(ys)]
    sd = median([abs(r) for r in res]) * 1.4826
    return a, b, sd


def forecast_agent(rows: list[dict], today: _dt.date) -> dict:
    cost, dbu = daily(rows, today, "cost"), daily(rows, today, "dbus")
    days = sorted(cost)[-30:]
    if len(days) < 7:
        return {"id": "forecast", "status": "info", "headline": "Need at least 7 days of usage to forecast",
                "series": []}
    yc, yd = [cost[d] for d in days], [dbu[d] for d in days]
    wf = [1.0] * 7
    if len(days) >= 28 and sum(yc):
        mid = median(yc)                                   # medians: a spike day doesn't skew its weekday
        for wd in range(7):
            v = [y for d, y in zip(days, yc) if _d(d).weekday() == wd]
            wf[wd] = (median(v) / mid) if v and mid else 1.0
    adj = [y / max(wf[_d(d).weekday()], 0.05) for d, y in zip(days, yc)]
    a, b, sd = _ols(adj)
    ad, bd, sdd = _ols(yd)
    n = len(days)
    month_end = _dt.date(today.year + (today.month == 12), today.month % 12 + 1, 1) - _dt.timedelta(days=1)
    first = today.replace(day=1)
    mtd = sum(v for k, v in cost.items() if k >= first.isoformat())
    mtd_d = sum(v for k, v in dbu.items() if k >= first.isoformat())
    fut, fut_d, series = 0.0, 0.0, [{"date": d, "actual": _r(y)} for d, y in zip(days, yc)]
    d, i = today, n
    while d <= month_end:
        p = max(0.0, (a + b * i) * wf[d.weekday()])
        fut += p
        fut_d += max(0.0, ad + bd * i)
        series.append({"date": d.isoformat(), "forecast": _r(p)})
        d += _dt.timedelta(days=1)
        i += 1
    rem = (month_end - today).days + 1
    band = max(1.28 * sd * math.sqrt(rem), 0.10 * fut)       # never a zero-width range
    nm_first = month_end + _dt.timedelta(days=1)
    nm_last = _dt.date(nm_first.year + (nm_first.month == 12), nm_first.month % 12 + 1, 1) - _dt.timedelta(days=1)
    nxt, j, dd = 0.0, i, nm_first
    while dd <= nm_last:
        nxt += max(0.0, (a + b * j) * wf[dd.weekday()])
        dd += _dt.timedelta(days=1)
        j += 1
    level = sum(adj) / n if n else 0
    trend_wk = (100 * b * 7 / level) if level else 0.0
    prev_first = (first - _dt.timedelta(days=1)).replace(day=1)
    full_prev = min(cost) <= prev_first.isoformat()          # only compare with a fully covered month
    last_month = sum(v for k, v in cost.items() if prev_first.isoformat() <= k < first.isoformat()) if full_prev else 0.0
    proj = mtd + fut
    status = "warn" if last_month and proj > last_month * 1.2 else "ok"
    last30 = _window(rows, today - _dt.timedelta(days=30), today)
    tot30 = _sum(last30) or 1
    by_prod = sorted(({"name": k, "share": _r(100 * v["cost"] / tot30, 1), "month_end": _r(proj * v["cost"] / tot30)}
                      for k, v in _group(last30, lambda r: r.get("product") or "OTHER").items()),
                     key=lambda x: -x["month_end"])[:6]
    return {"id": "forecast", "status": status,
            "headline": (f"Month-end ≈ ${proj:,.2f} (80%: ${max(mtd, proj - band):,.2f}–${proj + band:,.2f})"
                         + (f", {100 * (proj / last_month - 1):+.0f}% vs last month" if last_month else "")),
            "month": first.strftime("%B %Y"), "mtd_cost": _r(mtd), "mtd_dbus": _r(mtd_d, 1),
            "month_end_cost": _r(proj), "low": _r(max(mtd, proj - band)), "high": _r(proj + band),
            "month_end_dbus": _r(mtd_d + fut_d, 1), "next_month": nm_first.strftime("%B %Y"),
            "next_month_cost": _r(nxt), "last_month_cost": _r(last_month), "trend_pct_week": _r(trend_wk, 1),
            "weekday_factors": [_r(x, 2) for x in wf], "basis_days": n, "series": series, "by_product": by_prod,
            "method": "Linear trend on the last 30 days of weekday-adjusted daily cost; 80% interval from residuals"}


# ── 4. RCA Agent ────────────────────────────────────────────────────────────
def rca_agent(rows: list[dict], today: _dt.date, window: int = 7) -> dict:
    end = today - _dt.timedelta(days=1)
    cs, ps = end - _dt.timedelta(days=window - 1), end - _dt.timedelta(days=2 * window - 1)
    cur, prv = _window(rows, cs, end), _window(rows, ps, cs - _dt.timedelta(days=1))
    c, p = _sum(cur), _sum(prv)
    cd, pd = _sum(cur, "dbus"), _sum(prv, "dbus")
    delta = c - p

    def drivers(fn, dim, namer=lambda k: k):
        a, b = _group(cur, fn), _group(prv, fn)
        out = []
        for k in set(a) | set(b):
            x, y = a.get(k, {"cost": 0})["cost"], b.get(k, {"cost": 0})["cost"]
            if abs(x - y) >= 0.01:
                out.append({"dimension": dim, "name": namer(k), "current": _r(x), "prior": _r(y), "delta": _r(x - y),
                            "new": y < 0.01})
        return out

    names = {(r.get("wtype"), r.get("wid")): label(r) for r in rows}
    allx = (drivers(lambda r: r.get("product") or "OTHER", "Product")
            + drivers(lambda r: (r.get("wtype"), r.get("wid")), "Workload", lambda k: names.get(k, str(k)))
            + drivers(lambda r: r.get("sku") or "", "SKU"))
    for x in allx:
        x["share"] = _r(100 * x["delta"] / delta, 0) if abs(delta) > 0.01 else None
    up = sorted([x for x in allx if x["delta"] > 0], key=lambda x: -x["delta"])
    down = sorted([x for x in allx if x["delta"] < 0], key=lambda x: x["delta"])
    pp, cp = (p / pd if pd else 0), (c / cd if cd else 0)
    vol, price = (cd - pd) * pp, (cp - pp) * cd
    wl_up = [x for x in up if x["dimension"] == "Workload"][:3]
    lines = []
    if abs(delta) < 0.01:
        lines.append("Cost is flat week over week.")
    else:
        lines.append(f"Cost {'rose' if delta > 0 else 'fell'} ${abs(delta):,.2f} "
                     f"({(100 * delta / p) if p else 100:+.0f}%) — last {window} days ${c:,.2f} vs ${p:,.2f}.")
        lines.append(f"Usage (DBUs) explains ${vol:+,.2f}; price per DBU / SKU mix explains ${price:+,.2f}.")
        for x in wl_up:
            change = "new" if x["new"] else f"+${x['delta']:,.2f}"
            lines.append(f"{x['name']}: ${x['prior']:,.2f} → ${x['current']:,.2f} ({change})")
    status = "alert" if p and delta > 0.25 * p and delta > 5 else "warn" if delta > 0 and p and delta > 0.1 * p else "ok"
    return {"id": "rca", "status": status, "headline": lines[0], "explanation": lines,
            "window_days": window, "current": _r(c), "prior": _r(p), "delta": _r(delta),
            "pct": _r(100 * delta / p, 1) if p else None, "volume_effect": _r(vol), "price_effect": _r(price),
            "increases": up[:10], "decreases": down[:5],
            "period": {"current": [cs.isoformat(), end.isoformat()], "prior": [ps.isoformat(), (cs - _dt.timedelta(days=1)).isoformat()]}}


# ── 5. Recommendation Agent ─────────────────────────────────────────────────
_EFFORT = {"low": 1.0, "medium": 2.0, "high": 4.0}


def recommendation_agent(mon: dict, opt: dict, fc: dict, rca: dict, migration: dict | None = None) -> dict:
    recs = []

    def add(title, detail, agent, savings=None, effort="low", impact="medium", steps=None):
        recs.append({"title": title, "detail": detail, "agent": agent, "savings_month": _r(savings) if savings else None,
                     "effort": effort, "impact": impact, "steps": steps or []})

    for f in opt.get("findings", []):
        add(f"{f['resource_type']} “{f['resource']}”: {f['issue']}", f["fix"], "Resource Optimizer",
            f.get("savings_month"), "low" if f["severity"] != "low" else "medium",
            {"high": "high", "medium": "medium", "low": "low"}[f["severity"]])
    seen = set()
    for x in [i for i in rca.get("increases", []) if i["dimension"] == "Workload"][:3]:
        if x["delta"] >= 1:
            seen.add(x["name"])
            add(f"Review {x['name']} (+${x['delta']:,.2f}/week)",
                "It drove the week-over-week increase" + (" — it is new this week." if x["new"] else "."),
                "RCA Agent", x["delta"] * 4.3 * 0.3, "medium", "high" if (x.get("share") or 0) >= 30 else "medium",
                ["Check run frequency, data volume and cluster size against last week.",
                 "Use job clusters or serverless instead of all-purpose compute.",
                 "Switch full reloads to incremental where possible."])
    for s in mon.get("workload_spikes", [])[:3]:
        if s["name"] in seen:
            continue
        add(f"Investigate spike: {s['name']} at {s['ratio']}× its normal daily cost",
            f"${s['baseline_daily']:,.2f}/day → ${s['recent_daily']:,.2f}/day over the last 3 days.",
            "Cost Monitor", (s["recent_daily"] - s["baseline_daily"]) * 30 * 0.3, "medium", "high",
            ["Look for retries, a schedule change or a bigger input.", "Add a budget alert for this workload."])
    for s in mon.get("new_spend", [])[:2]:
        add(f"New spender: {s['name']}", f"${s['cost_3d']:,.2f} in 3 days with no spend before.", "Cost Monitor",
            None, "low", "medium", ["Confirm the owner expects this cost; tag it for chargeback."])
    if fc.get("last_month_cost") and fc.get("month_end_cost") and fc["month_end_cost"] > fc["last_month_cost"] * 1.2:
        add(f"Set a budget: month-end is heading to ${fc['month_end_cost']:,.2f}",
            f"{100 * (fc['month_end_cost'] / fc['last_month_cost'] - 1):.0f}% above last month (${fc['last_month_cost']:,.2f}).",
            "Forecast Agent", None, "low", "medium",
            [f"Create an account budget at ${fc['high']:,.2f} with alerts at 80% and 100%."])
    for t in (migration or {}).get("recommendations", [])[:3]:
        if "No migration compute" in t:
            continue
        add("Migration: " + t.split(" — ")[0][:110], t, "Migration Costs", None, "medium", "medium")
    for r in recs:
        r["priority"] = _r(((r["savings_month"] or 0) + {"high": 30, "medium": 10, "low": 3}[r["impact"]])
                           / _EFFORT[r["effort"]], 1)
    recs.sort(key=lambda r: -r["priority"])
    # optimizer fixes overlap per resource, so use its combined figure instead of summing them
    total = (opt.get("savings_month") or 0) + sum(r["savings_month"] or 0 for r in recs if r["agent"] != "Resource Optimizer")
    quick = [r for r in recs if r["effort"] == "low" and r["savings_month"]]
    return {"id": "recommend", "status": "warn" if recs else "ok",
            "headline": (f"{len(recs)} prioritised action(s) — ≈ ${total:,.2f}/month potential, "
                         f"{len(quick)} quick win(s)" if recs else "No savings opportunities right now"),
            "recommendations": recs[:25], "savings_month": _r(total), "quick_wins": len(quick)}


# ── 6. Reporting Agent ──────────────────────────────────────────────────────
REPORT_SYSTEM = (
    "You are the Reporting Agent in a Databricks FinOps team of six read-only agents (Cost Monitor, Resource "
    "Optimizer, Forecast, RCA, Recommendation, Reporting). Write an executive cost report in Markdown for a CIO / "
    "data platform lead:\n"
    "## Executive summary — 3 bullets: spend, trend, biggest risk.\n"
    "## Spend & forecast — month to date, month-end range, next month, trend.\n"
    "## What changed and why — the RCA drivers in plain words.\n"
    "## Anomalies — only real ones from the Cost Monitor.\n"
    "## Savings plan — top actions as a table: Action | Owner area | Est. monthly saving | Effort.\n"
    "## Next steps — 3 numbered items.\n"
    "Use only the numbers given. Currency is USD at list price. Keep it under 450 words. Never invent resources.")


def report_context(agents: dict, meta: dict) -> str:
    import json
    slim = {
        "meta": meta,
        "monitor": {k: agents["monitor"].get(k) for k in ("headline", "anomalies", "workload_spikes", "new_spend",
                                                         "typical_daily")},
        "optimizer": {"headline": agents["optimizer"]["headline"], "savings_month": agents["optimizer"]["savings_month"],
                      "findings": agents["optimizer"]["findings"][:10]},
        "forecast": {k: v for k, v in agents["forecast"].items() if k not in ("series", "weekday_factors")},
        "rca": {k: agents["rca"].get(k) for k in ("explanation", "current", "prior", "delta", "pct", "volume_effect",
                                                 "price_effect", "increases", "decreases")},
        "recommend": {"headline": agents["recommend"]["headline"],
                      "top": agents["recommend"]["recommendations"][:8]},
    }
    return json.dumps(slim, default=str)[:22000]


def fallback_report(agents: dict, meta: dict) -> str:
    fc, rca, opt, mon, rec = (agents[k] for k in ("forecast", "rca", "optimizer", "monitor", "recommend"))
    out = [f"## Executive summary",
           f"- {fc.get('headline', '')}",
           f"- {rca.get('headline', '')}",
           f"- {rec.get('headline', '')}",
           "", "## Spend & forecast"]
    if fc.get("mtd_cost") is not None:
        out.append(f"- {fc['month']}: ${fc['mtd_cost']:,.2f} so far; month-end ≈ ${fc['month_end_cost']:,.2f} "
                   f"(80%: ${fc['low']:,.2f}–${fc['high']:,.2f}); {fc['next_month']} ≈ ${fc['next_month_cost']:,.2f}.")
    out += ["", "## What changed and why"] + [f"- {x}" for x in rca.get("explanation", [])]
    out += ["", "## Anomalies"]
    out += [f"- {a['date']}: ${a['cost']:,.2f} vs ~${a['expected']:,.2f} expected ({a['z']}σ)" for a in mon.get("anomalies", [])] \
        or ["- None detected."]
    out += ["", "## Savings plan", "| Action | Agent | Est. monthly saving | Effort |", "|---|---|---|---|"]
    for r in rec.get("recommendations", [])[:8]:
        out.append(f"| {r['title']} | {r['agent']} | {('$%.2f' % r['savings_month']) if r['savings_month'] else '—'} | {r['effort']} |")
    out += ["", "## Next steps", "1. Apply the low-effort compute fixes from the Resource Optimizer.",
            "2. Review the top cost driver from the RCA Agent with its owner.",
            "3. Set a budget alert at the forecast's upper bound."]
    out.append(f"\n_Source: {meta.get('source')} · generated {meta.get('generated_at')} · read-only analysis_")
    return "\n".join(out)


# ── orchestration ───────────────────────────────────────────────────────────
def run_all(rows: list[dict], clusters: list[dict], warehouses: list[dict], util: dict, today: _dt.date,
            now_ms: int, migration: dict | None = None, activity: list[dict] | None = None,
            wakers: dict | None = None, period: tuple | None = None) -> dict:
    mon = cost_monitor(rows, today)
    opt = resource_optimizer(clusters, warehouses, rows, util, today, now_ms, activity, wakers)
    fc = forecast_agent(rows, today)
    rca = rca_agent(rows, today)
    rec = recommendation_agent(mon, opt, fc, rca, migration)
    last30 = _window(rows, today - _dt.timedelta(days=29), today)
    ps, pe, pl = period or (today - _dt.timedelta(days=29), today, "last 30 days")
    per = period_summary(rows, ps, pe, today, pl)
    return {"agents": {"monitor": mon, "optimizer": opt, "forecast": fc, "rca": rca, "recommend": rec},
            "period": per,
            "totals": {"cost_30d": _r(_sum(last30)), "dbus_30d": _r(_sum(last30, "dbus"), 1),
                       "savings_month": rec["savings_month"], "anomalies": len(mon["anomalies"]),
                       "month_end": fc.get("month_end_cost"), "wow_pct": rca.get("pct"),
                       "period_cost": per["cost"], "period_dbus": per["dbus"]}}


# ── Excel export ────────────────────────────────────────────────────────────
def optimisation_sheets(o: dict) -> list[dict]:
    """Cost Optimisation result -> sheets for xlsx_export.build_workbook."""
    per, tot, ag = o.get("period") or {}, o.get("totals") or {}, o.get("agents") or {}
    mon, opt, fc = ag.get("monitor") or {}, ag.get("optimizer") or {}, ag.get("forecast") or {}
    rca, rec = ag.get("rca") or {}, ag.get("recommend") or {}
    summary = [
        ["Period", per.get("label")], ["From", per.get("start")], ["To", per.get("end")], ["Days", per.get("days")],
        ["Spend in period ($)", per.get("cost")], ["DBUs in period", per.get("dbus")],
        ["Average per day ($)", per.get("per_day")],
        ["Last 30 days spend ($)", tot.get("cost_30d")], ["Last 30 days DBUs", tot.get("dbus_30d")],
        ["Potential savings per month ($)", tot.get("savings_month")],
        ["Anomalous days (last 2 weeks)", tot.get("anomalies")],
        ["Month-end forecast ($)", tot.get("month_end")], ["Week-over-week change (%)", tot.get("wow_pct")],
        ["Cost source", o.get("source")], ["DBU price used ($/DBU)", o.get("dbu_price")],
        ["Generated (UTC)", o.get("generated_at")],
    ] + [["Note", n] for n in (o.get("notes") or [])]
    agents = [[name, (a or {}).get("status"), (a or {}).get("headline")]
              for name, a in (("Cost Monitor", mon), ("Resource Optimizer", opt), ("Forecast Agent", fc),
                              ("RCA Agent", rca), ("Recommendation Agent", rec))]

    def split(key):
        return [[x.get("name"), x.get("cost"), x.get("dbus"), x.get("share")] for x in per.get(key) or []]

    brk = ["Name", "Cost ($)", "DBUs", "Share (%)"]
    return [
        {"name": "Summary", "headers": ["Metric", "Value"], "rows": summary},
        {"name": "Agents", "headers": ["Agent", "Status", "Finding"], "rows": agents},
        {"name": "By product", "headers": brk, "rows": split("by_product"), "money": ["Cost ($)"]},
        {"name": "By workload", "headers": brk, "rows": split("by_workload"), "money": ["Cost ($)"]},
        {"name": "By SKU", "headers": brk, "rows": split("by_sku"), "money": ["Cost ($)"]},
        {"name": "Daily spend", "headers": ["Date", "Cost ($)"],
         "rows": [[d.get("date"), d.get("cost")] for d in per.get("daily") or []], "money": ["Cost ($)"]},
        {"name": "Recommendations",
         "headers": ["Priority", "Action", "Detail", "Agent", "Savings / month ($)", "Effort", "Impact", "Steps"],
         "rows": [[r.get("priority"), r.get("title"), r.get("detail"), r.get("agent"), r.get("savings_month"),
                   r.get("effort"), r.get("impact"), " | ".join(r.get("steps") or [])]
                  for r in rec.get("recommendations") or rec.get("items") or []],
         "money": ["Savings / month ($)"]},
        {"name": "Optimisations",
         "headers": ["Type", "Resource", "Severity", "Issue", "Fix", "Cost 30d ($)", "Savings / month ($)", "Evidence"],
         "rows": [[f.get("resource_type"), f.get("resource"), f.get("severity"), f.get("issue"), f.get("fix"),
                   f.get("cost_30d"), f.get("savings_month"), f.get("evidence")] for f in opt.get("findings") or []],
         "money": ["Cost 30d ($)", "Savings / month ($)"]},
        {"name": "Anomalies", "headers": ["Date", "Cost ($)", "Expected ($)", "Excess ($)", "Above expected (%)", "z-score"],
         "rows": [[a.get("date"), a.get("cost"), a.get("expected"), a.get("excess"), a.get("pct"), a.get("z")]
                  for a in mon.get("anomalies") or []],
         "money": ["Cost ($)", "Expected ($)", "Excess ($)"]},
        {"name": "Forecast", "headers": ["Metric", "Value"],
         "rows": [["Month", fc.get("month")], ["Month to date ($)", fc.get("mtd_cost")],
                  ["Month-end forecast ($)", fc.get("month_end_cost")], ["Low ($)", fc.get("low")],
                  ["High ($)", fc.get("high")], ["Last month ($)", fc.get("last_month_cost")],
                  ["Next month", fc.get("next_month")], ["Next month forecast ($)", fc.get("next_month_cost")],
                  ["Headline", fc.get("headline")]]},
        {"name": "RCA", "headers": ["Explanation"], "rows": [[line] for line in rca.get("explanation") or []]},
    ]
