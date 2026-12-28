"""Failure Forecast — predictive failure detection for Databricks job runs.

Pure-Python statistics over the job run history (no extra dependencies):

per job (grouped by run name, so re-created jobs keep their history)
  * failure propensity   — recency-weighted failure rate, shrunk toward the
                           workspace rate (Beta prior) so 1-2 runs don't swing it
  * streak / flapping    — consecutive failures, success↔failure switches
  * duration anomaly     — robust z-score (median / MAD) of the latest run,
                           and live overrun for runs still going
  * duration drift       — Theil–Sen slope of recent successful runs →
                           projected next duration and % growth per run
  * recurring error      — same root-cause category in recent failures
  * staleness            — time since last success vs the usual gap

workspace
  * daily failure-rate control chart (EWMA + 3σ binomial limit)
  * hour-of-day hotspots (failure rate well above the overall rate)
  * contention — failure rate when many runs overlap vs when few do

Signals combine in a transparent logistic model; every point of risk comes
with a plain-language reason, so the score is explainable, not a black box.
"""

from __future__ import annotations

import math
import re
import time
from collections import defaultdict
from statistics import median

import job_diagnostics as jd

DONE = ("success", "failed")
HALF_LIFE_RUNS = 5          # recency weighting for the failure rate
PRIOR_STRENGTH = 4          # pseudo-runs of the workspace rate mixed into each job
HIGH, MEDIUM = 0.60, 0.30   # risk bands


def job_key(run_name: str) -> str:
    n = re.sub(r"\s+", " ", (run_name or "").strip())
    n = re.sub(r"\s*\(\s*(retry|repair)[^)]*\)\s*$", "", n, flags=re.I)
    return n or "(unnamed job)"


def short_name(run_name: str) -> str:
    return re.sub(r"^Migration Studio\s*-\s*", "", run_name or "")


def _sigmoid(x: float) -> float:
    return 1.0 / (1.0 + math.exp(-x))


def robust_z(x: float, xs: list[float]) -> float:
    """(x - median) / (1.4826·MAD); falls back to a % of the median when MAD is 0."""
    if len(xs) < 3:
        return 0.0
    m = median(xs)
    mad = median([abs(v - m) for v in xs]) * 1.4826
    scale = mad if mad > 0 else max(m * 0.1, 1.0)
    return (x - m) / scale


def theil_sen(ys: list[float]) -> float:
    """Median pairwise slope (per step); robust to a single outlier run."""
    n = len(ys)
    if n < 3:
        return 0.0
    slopes = [(ys[j] - ys[i]) / (j - i) for i in range(n) for j in range(i + 1, n)]
    return median(slopes)


def weighted_fail_rate(statuses: list[str], prior: float) -> tuple[float, float]:
    """Recency-weighted failure rate (newest last) with a Beta prior. Returns (rate, effective_n)."""
    lam = 0.5 ** (1 / HALF_LIFE_RUNS)
    w_tot = w_fail = 0.0
    for age, st in enumerate(reversed(statuses)):
        w = lam ** age
        w_tot += w
        w_fail += w if st == "failed" else 0.0
    a = prior * PRIOR_STRENGTH
    return (w_fail + a) / (w_tot + PRIOR_STRENGTH), w_tot


# ── per job ─────────────────────────────────────────────────────────────────
def score_job(runs: list[dict], prior: float, now_ms: int | None = None, contention: float = 0.0) -> dict:
    """runs: slim runs of one job (any order). Returns risk, probability, reasons and the evidence."""
    now_ms = now_ms or int(time.time() * 1000)
    runs = sorted(runs, key=lambda r: r.get("start_time") or 0)
    done = [r for r in runs if r["status"] in DONE]
    live = [r for r in runs if r["status"] in ("running", "pending")]
    statuses = [r["status"] for r in done]
    last = runs[-1] if runs else {}
    reasons, logit = [], -2.4

    rate, eff_n = weighted_fail_rate(statuses, prior)
    raw_fail = sum(1 for s in statuses if s == "failed")
    logit += 4.0 * rate
    if raw_fail:
        recent = statuses[-5:]
        reasons.append({"signal": "failure_rate", "weight": round(4.0 * rate, 2),
                        "text": f"Failed {recent.count('failed')} of the last {len(recent)} runs "
                                f"({raw_fail}/{len(statuses)} in the window)"})

    streak = 0
    for s in reversed(statuses):
        if s != "failed":
            break
        streak += 1
    if streak:
        w = 0.7 * min(streak, 3)
        logit += w
        reasons.append({"signal": "streak", "weight": round(w, 2),
                        "text": f"{streak} failure{'s' if streak > 1 else ''} in a row — not recovering on its own"})

    flips = sum(1 for a, b in zip(statuses, statuses[1:]) if a != b)
    flap = flips / (len(statuses) - 1) if len(statuses) > 2 else 0.0
    if flap >= 0.5 and len(statuses) >= 4:
        logit += 0.6
        reasons.append({"signal": "flapping", "weight": 0.6,
                        "text": f"Flapping: status switched {flips} times in {len(statuses)} runs (intermittent cause)"})

    # duration anomaly (successful runs are the baseline)
    ok_durs = [r["duration_ms"] / 1000 for r in done if r["status"] == "success" and r.get("duration_ms")]
    dz, overrun = 0.0, None
    if done and done[-1].get("duration_ms") and len(ok_durs) >= 4:
        base = ok_durs[:-1] if done[-1]["status"] == "success" else ok_durs
        dz = robust_z(done[-1]["duration_ms"] / 1000, base)
        if dz >= 3:
            w = min(0.35 * (dz - 2), 1.2)
            logit += w
            reasons.append({"signal": "duration_anomaly", "weight": round(w, 2),
                            "text": f"Last run took {_fmt(done[-1]['duration_ms'] / 1000)} — {dz:.1f}σ above its "
                                    f"normal {_fmt(median(base))}"})
    if live and len(ok_durs) >= 3:
        el = (now_ms - (live[-1].get("start_time") or now_ms)) / 1000
        p95 = sorted(ok_durs)[max(0, math.ceil(0.95 * len(ok_durs)) - 1)]
        if el > p95 * 1.5 and el > 300:
            overrun = round(el / p95, 1)
            logit += 0.9
            reasons.append({"signal": "overrun", "weight": 0.9,
                            "text": f"Running now for {_fmt(el)} — {overrun}× its usual worst case ({_fmt(p95)})"})

    # drift: steadily longer runs predict timeouts / capacity failures
    recent_ok = ok_durs[-10:]
    slope = theil_sen(recent_ok)
    med_ok = median(recent_ok) if recent_ok else 0
    growth = (slope / med_ok * 100) if med_ok else 0.0
    projected = (recent_ok[-1] + slope) if recent_ok else None
    if growth >= 8 and len(recent_ok) >= 4:
        w = min(0.04 * growth, 1.0)
        logit += w
        reasons.append({"signal": "drift", "weight": round(w, 2),
                        "text": f"Getting slower: +{growth:.0f}% per run (next ≈ {_fmt(projected)})"})

    # recurring error category
    cats = [jd.classify(r.get("state_message") or "")["category"] for r in done[-6:] if r["status"] == "failed"]
    cats = [c for c in cats if c != "UNCLASSIFIED"]
    top_cat = max(set(cats), key=cats.count) if cats else ""
    if top_cat and cats.count(top_cat) >= 2:
        logit += 0.5
        reasons.append({"signal": "recurring_error", "weight": 0.5,
                        "text": f"Same root cause keeps returning: {top_cat.replace('_', ' ').title()} "
                                f"({cats.count(top_cat)}×)"})

    # staleness: no success for much longer than the usual gap between runs
    starts = [r["start_time"] for r in runs if r.get("start_time")]
    gaps = [b - a for a, b in zip(starts, starts[1:]) if b > a]
    last_ok = max((r.get("end_time") or r.get("start_time") or 0 for r in done if r["status"] == "success"), default=0)
    if gaps and statuses and statuses[-1] == "failed" and last_ok:
        since = now_ms - last_ok
        if since > 3 * median(gaps) and since > 6 * 3600 * 1000:
            logit += 0.4
            reasons.append({"signal": "stale", "weight": 0.4,
                            "text": f"No successful run for {_fmt(since / 1000)} (usually every {_fmt(median(gaps) / 1000)})"})

    if contention > 0 and raw_fail:
        logit += contention
        reasons.append({"signal": "contention", "weight": round(contention, 2),
                        "text": "Fails more often when many jobs run at once (workspace contention)"})

    prob = _sigmoid(logit)
    if not statuses and not live:
        prob = prior
    level = "high" if prob >= HIGH else "medium" if prob >= MEDIUM else "low"
    confidence = "high" if len(statuses) >= 8 else "medium" if len(statuses) >= 4 else "low"
    reasons.sort(key=lambda r: -r["weight"])
    return {
        "job": job_key(last.get("run_name", "")), "name": short_name(job_key(last.get("run_name", ""))),
        "job_id": last.get("job_id"), "probability": round(prob, 3), "risk": round(prob * 100),
        "level": level, "confidence": confidence, "reasons": reasons,
        "runs": len(runs), "finished": len(statuses), "failures": raw_fail,
        "fail_rate": round(rate, 3), "streak": streak, "flapping": round(flap, 2),
        "duration_z": round(dz, 2), "overrun_x": overrun, "growth_pct": round(growth, 1),
        "median_s": round(med_ok) if med_ok else None, "projected_s": round(projected) if projected else None,
        "top_error": top_cat, "last_status": last.get("status"), "last_run_id": last.get("run_id"),
        "last_start": last.get("start_time"), "last_url": last.get("url", ""),
        "last_failed_run_id": next((r["run_id"] for r in reversed(done) if r["status"] == "failed"), None),
        "spark": [r["status"] for r in runs[-14:]],
        "migration": bool(last.get("migration")),
    }


def _fmt(sec) -> str:
    if sec is None:
        return "—"
    s = int(sec)
    if s < 60:
        return f"{s}s"
    m, h = s // 60, s // 3600
    if h >= 48:
        return f"{h // 24}d"
    return f"{h}h {m % 60}m" if h else f"{m}m {s % 60}s"


# ── workspace ───────────────────────────────────────────────────────────────
def control_chart(runs: list[dict], tz_offset_min: int = 0) -> dict:
    """Daily failure rate with an EWMA centre line and a 3σ binomial upper limit."""
    by = defaultdict(lambda: [0, 0])
    for r in runs:
        if r["status"] in DONE and r.get("start_time"):
            day = time.strftime("%Y-%m-%d", time.gmtime(r["start_time"] / 1000 + tz_offset_min * 60))
            by[day][1] += 1
            by[day][0] += r["status"] == "failed"
    days = sorted(by)
    tot_f = sum(by[d][0] for d in days)
    tot_n = sum(by[d][1] for d in days)
    p_bar = tot_f / tot_n if tot_n else 0.0
    ew, alpha, points = None, 0.3, []
    for d in days:
        f, n = by[d]
        rate = f / n
        base = ew if ew is not None else p_bar
        ucl = min(1.0, base + 3 * math.sqrt(max(base * (1 - base), 1e-4) / n))
        out = n >= 3 and rate > ucl and f >= 2
        points.append({"day": d, "runs": n, "failed": f, "rate": round(rate, 3),
                       "centre": round(base, 3), "ucl": round(ucl, 3), "anomaly": out})
        ew = rate if ew is None else alpha * rate + (1 - alpha) * ew
    return {"points": points, "overall_rate": round(p_bar, 3), "runs": tot_n, "failed": tot_f,
            "anomalies": [p for p in points if p["anomaly"]]}


def hour_hotspots(runs: list[dict], tz_offset_min: int = 0, min_runs: int = 4) -> list[dict]:
    by = defaultdict(lambda: [0, 0])
    for r in runs:
        if r["status"] in DONE and r.get("start_time"):
            h = int((r["start_time"] / 1000 + tz_offset_min * 60) // 3600 % 24)
            by[h][1] += 1
            by[h][0] += r["status"] == "failed"
    tot_n = sum(v[1] for v in by.values())
    p = sum(v[0] for v in by.values()) / tot_n if tot_n else 0
    out = []
    for h, (f, n) in by.items():
        if n < min_runs or f < 2:
            continue
        rate = f / n
        z = (rate - p) / math.sqrt(max(p * (1 - p), 1e-4) / n)
        if z >= 2 and rate >= p + 0.1:
            out.append({"hour": h, "runs": n, "failed": f, "rate": round(rate, 3), "z": round(z, 1)})
    return sorted(out, key=lambda x: -x["z"])


def contention(runs: list[dict]) -> dict:
    """Failure rate for runs that started while many others were running vs few."""
    done = [r for r in runs if r["status"] in DONE and r.get("start_time")]
    iv = [(r["start_time"], r.get("end_time") or r["start_time"] + (r.get("duration_ms") or 0)) for r in done]
    conc = []
    for i, r in enumerate(done):
        s = r["start_time"]
        conc.append(sum(1 for j, (a, b) in enumerate(iv) if j != i and a <= s < b))
    if len(done) < 12 or not any(conc):
        return {"detected": False, "weight": 0.0}
    cut = sorted(conc)[len(conc) // 2]
    hi = [r for r, c in zip(done, conc) if c > cut]
    lo = [r for r, c in zip(done, conc) if c <= cut]
    if len(hi) < 5 or len(lo) < 5:
        return {"detected": False, "weight": 0.0}
    fr = lambda xs: sum(1 for r in xs if r["status"] == "failed") / len(xs)
    rh, rl = fr(hi), fr(lo)
    det = rh >= rl + 0.15 and rh >= 2 * max(rl, 0.02)
    return {"detected": det, "weight": 0.4 if det else 0.0, "high_rate": round(rh, 3), "low_rate": round(rl, 3),
            "threshold": cut + 1, "high_runs": len(hi), "low_runs": len(lo), "max_concurrency": max(conc)}


def forecast(runs: list[dict], tz_offset_min: int = 0, now_ms: int | None = None) -> dict:
    """Full forecast from slim runs."""
    groups = defaultdict(list)
    for r in runs:
        groups[job_key(r.get("run_name", ""))].append(r)
    done = [r for r in runs if r["status"] in DONE]
    prior = (sum(1 for r in done if r["status"] == "failed") + 1) / (len(done) + 10) if done else 0.1
    cont = contention(runs)
    jobs = [score_job(g, prior, now_ms, cont["weight"]) for g in groups.values()]
    jobs.sort(key=lambda j: (-j["probability"], -j["failures"], j["name"]))
    chart = control_chart(runs, tz_offset_min)
    count = lambda lv: sum(1 for j in jobs if j["level"] == lv)
    return {
        "summary": {"jobs": len(jobs), "high": count("high"), "medium": count("medium"), "low": count("low"),
                    "runs": len(runs), "workspace_fail_rate": chart["overall_rate"],
                    "anomaly_days": len(chart["anomalies"]),
                    "expected_failures_next": round(sum(j["probability"] for j in jobs), 1)},
        "jobs": jobs, "control_chart": chart, "hotspots": hour_hotspots(runs, tz_offset_min),
        "contention": cont, "prior": round(prior, 3), "generated_at": int(time.time() * 1000),
    }


# ── AI agent ────────────────────────────────────────────────────────────────
AGENT_PLAN = (
    "You are a Databricks reliability agent. You get a statistical failure forecast for migration jobs. "
    "Choose at most 3 jobs whose latest failure you want to inspect before advising (prefer high risk, recurring "
    "errors, streaks). Reply with JSON only: {\"investigate\": [\"<job>\", ...], \"why\": \"<one sentence>\"}.")

AGENT_BRIEF = (
    "You are a Databricks reliability agent (SRE). Using the statistical forecast and the evidence you collected, "
    "write a short, professional predictive-failure brief in Markdown with these sections:\n"
    "## Outlook — one or two sentences: how many jobs are likely to fail next and why.\n"
    "## Watch list — the top risks, one bullet each: job, risk %, the driving signal, what will break.\n"
    "## Prevent it now — numbered, concrete actions (settings, SQL, cluster/capacity, scheduling, credentials) "
    "that stop the predicted failures before the next run.\n"
    "## Patterns — workspace-level findings (anomalous days, hour hotspots, contention, slowing jobs).\n"
    "## Confidence — High/Medium/Low with the reason (history size, signal agreement).\n"
    "Only use facts from the data. Never invent table names, numbers or errors. Be concise.")


def agent_context(fc: dict, top: int = 15) -> str:
    import json
    jobs = [{k: j[k] for k in ("job", "risk", "level", "confidence", "failures", "finished", "streak", "flapping",
                               "duration_z", "overrun_x", "growth_pct", "median_s", "projected_s", "top_error",
                               "last_status")} | {"reasons": [r["text"] for r in j["reasons"][:4]]}
            for j in fc["jobs"][:top]]
    ws = {"summary": fc["summary"], "anomalous_days": fc["control_chart"]["anomalies"][-5:],
          "hour_hotspots_utc_offset_applied": fc["hotspots"][:4], "contention": fc["contention"]}
    return json.dumps({"jobs": jobs, "workspace": ws}, default=str)[:20000]


def parse_plan(text: str, jobs: list[dict], limit: int = 3) -> list[str]:
    """Job keys the model asked for; falls back to the riskiest jobs that have a failed run."""
    import json
    names = {j["job"]: j for j in jobs}
    picked = []
    m = re.search(r"\{.*\}", text or "", re.S)
    if m:
        try:
            for n in json.loads(m.group(0)).get("investigate", [])[:limit]:
                n = str(n)
                hit = n if n in names else next((k for k in names if n and (n in k or names[k]["name"] == n)), None)
                if hit and hit not in picked and names[hit]["last_failed_run_id"]:
                    picked.append(hit)
        except (ValueError, AttributeError):
            pass
    for j in jobs:
        if len(picked) >= limit:
            break
        if j["job"] not in picked and j["last_failed_run_id"] and j["level"] != "low":
            picked.append(j["job"])
    return picked[:limit]
