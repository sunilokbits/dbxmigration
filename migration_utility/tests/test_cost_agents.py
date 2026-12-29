"""Cost Optimisation agents: monitor, optimizer, forecast, RCA, recommendations, report; routes."""

import datetime as dt
import os
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import cost_agents as ca

TODAY = dt.date(2026, 12, 29)


def rows_for(days=45, base=100.0, spike_day=None, spike=0.0, extra_last_week=0.0):
    out = []
    for i in range(days, 0, -1):
        d = TODAY - dt.timedelta(days=i)
        c = base + (i % 3)
        if d == spike_day:
            c += spike
        out.append({"d": d.isoformat(), "product": "JOBS", "sku": "JOBS_COMPUTE", "wtype": "job", "wid": "1",
                    "wname": "Nightly ETL", "cluster_id": None, "cost": c, "dbus": c / 0.15})
        if extra_last_week and i <= 7:
            out.append({"d": d.isoformat(), "product": "SQL", "sku": "SQL_PRO", "wtype": "warehouse", "wid": "w1",
                        "wname": None, "cluster_id": None, "cost": extra_last_week, "dbus": extra_last_week / 0.7})
    return out


class TestMonitor(unittest.TestCase):
    def test_flags_spike_day_only(self):
        sd = TODAY - dt.timedelta(days=3)
        m = ca.cost_monitor(rows_for(spike_day=sd, spike=400), TODAY)
        self.assertEqual([a["date"] for a in m["anomalies"]], [sd.isoformat()])
        self.assertEqual(m["status"], "alert")

    def test_quiet_series_is_ok(self):
        m = ca.cost_monitor(rows_for(), TODAY)
        self.assertEqual((m["status"], m["anomalies"]), ("ok", []))

    def test_new_spender(self):
        m = ca.cost_monitor(rows_for(extra_last_week=50), TODAY)
        self.assertTrue(m["new_spend"] or m["workload_spikes"])


class TestOptimizer(unittest.TestCase):
    def test_cluster_and_warehouse_findings(self):
        now = int(dt.datetime(2026, 12, 29, 12).timestamp() * 1000)
        clusters = [{"cluster_id": "c1", "cluster_name": "shared", "cluster_source": "UI", "autotermination_minutes": 0,
                     "state": "RUNNING", "last_activity_time": now - 3 * 3600 * 1000, "num_workers": 8,
                     "spark_version": "11.3.x-scala2.12"},
                    {"cluster_id": "jobc", "cluster_source": "JOB", "autotermination_minutes": 0}]
        whs = [{"id": "w1", "name": "BI", "auto_stop_mins": 45, "warehouse_type": "PRO", "enable_serverless_compute": False}]
        rows = [{"d": (TODAY - dt.timedelta(days=i)).isoformat(), "cluster_id": "c1", "wtype": "cluster", "wid": "c1",
                 "cost": 10.0, "dbus": 20} for i in range(1, 31)]
        rows += [{"d": (TODAY - dt.timedelta(days=i)).isoformat(), "wtype": "warehouse", "wid": "w1", "cost": 5.0,
                  "dbus": 7} for i in range(1, 31)]
        o = ca.resource_optimizer(clusters, whs, rows, {"c1": {"cpu": 7.0, "mem": 20.0, "samples": 50}}, TODAY, now)
        issues = " | ".join(f["issue"] for f in o["findings"])
        for s in ("No auto-termination", "idle", "Oversized", "Fixed size", "Old runtime", "Auto-stop is 45"):
            self.assertIn(s, issues)
        self.assertNotIn("jobc", str(o["findings"]))
        top = o["findings"][0]
        self.assertEqual((top["resource"], top["savings_month"]), ("shared", 105.0))   # 35% of $300
        self.assertEqual(o["status"], "alert")
        self.assertLess(o["savings_month"], 300 + 150)           # never more than the resources cost
        self.assertLess(sum(f["savings_month"] for f in o["findings"] if f["resource"] == "shared"), 400)


class TestForecastAndRca(unittest.TestCase):
    def test_forecast_projects_month(self):
        f = ca.forecast_agent(rows_for(), TODAY)
        self.assertEqual(f["month"], "December 2026")
        self.assertGreater(f["month_end_cost"], f["mtd_cost"])
        self.assertLessEqual(f["low"], f["month_end_cost"])
        self.assertLessEqual(f["month_end_cost"], f["high"])
        self.assertEqual(f["next_month"], "January 2027")
        self.assertAlmostEqual(f["next_month_cost"], 31 * 101, delta=31 * 15)

    def test_partial_last_month_not_compared_and_spike_robust(self):
        f = ca.forecast_agent(rows_for(spike_day=TODAY - dt.timedelta(days=2), spike=2000), TODAY)
        self.assertEqual(f["last_month_cost"], 0.0)                    # history starts mid-November
        self.assertNotIn("vs last month", f["headline"])
        self.assertAlmostEqual(f["next_month_cost"], 31 * 101, delta=31 * 15)   # one spike doesn't bend the trend

    def test_forecast_needs_history(self):
        self.assertEqual(ca.forecast_agent(rows_for(days=3), TODAY)["status"], "info")

    def test_rca_finds_new_warehouse_as_driver(self):
        r = ca.rca_agent(rows_for(extra_last_week=40), TODAY)
        self.assertAlmostEqual(r["delta"], 280, delta=5)
        top = [x for x in r["increases"] if x["dimension"] == "Workload"][0]
        self.assertTrue(top["new"])
        self.assertIn("SQL warehouse", top["name"])
        self.assertEqual(r["status"], "alert")
        self.assertAlmostEqual(r["volume_effect"] + r["price_effect"], r["delta"], delta=0.5)


class TestRecommendAndReport(unittest.TestCase):
    def test_ranked_and_report(self):
        out = ca.run_all(rows_for(extra_last_week=40), [{"cluster_id": "c", "cluster_name": "x", "cluster_source": "UI",
                                                         "autotermination_minutes": 0}], [], {}, TODAY, 0,
                         {"recommendations": ["5% of compute was spent on failed runs — fix it."]})
        recs = out["agents"]["recommend"]["recommendations"]
        self.assertTrue(recs)
        self.assertEqual(recs, sorted(recs, key=lambda r: -r["priority"]))
        self.assertIn("Migration Costs", {r["agent"] for r in recs})
        names = [r["title"] for r in recs if "SQL warehouse w1" in r["title"]]
        self.assertEqual(len(names), 1, names)                          # RCA and spike don't duplicate
        rep = ca.fallback_report(out["agents"], {"source": "test", "generated_at": "now"})
        self.assertIn("## Savings plan", rep)
        self.assertLess(len(ca.report_context(out["agents"], {})), 22001)

    def test_sql_is_workspace_scoped(self):
        self.assertIn("u.workspace_id = '123'", ca.billing_sql("123"))
        self.assertNotIn("endpoint_name", ca.billing_sql("123", minimal=True))
        self.assertNotIn("workspace_id", ca.billing_sql("abc"))


USER = {"email": "u@example.invalid", "role": "Admin", "display_name": "U"}


@patch("routes.auth.get_current_user", return_value=USER)
class TestRoutes(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import app as flask_app
        cls.client = flask_app.app.test_client()

    def _fake(self):
        return ca.run_all(rows_for(), [], [], {}, TODAY, 0) | {"source": "test", "notes": [], "generated_at": "now",
                                                               "rows": 45, "grant_sql": "", "cached_at": 0}

    def test_optimisation_and_report_fallback(self, *_):
        import model_gateway as mg
        with patch("routes.finops.build_optimisation", return_value=self._fake()):
            d = self.client.get("/api/v1/finops/optimisation").get_json()
            self.assertTrue(d["success"], d)
            self.assertEqual(set(d["agents"]), {"monitor", "optimizer", "forecast", "rca", "recommend"})
            with patch.object(mg, "chat_models", return_value=[]), \
                    patch.object(mg, "invoke", side_effect=mg.ModelError("x", 502)):
                r = self.client.post("/api/v1/finops/optimisation/report", json={}).get_json()
            self.assertTrue(r["success"])
            self.assertFalse(r["ai"])
            self.assertIn("## Executive summary", r["report"])
            with patch.object(mg, "chat_models", return_value=[{"name": "databricks-claude-opus-5-5"}]), \
                    patch.object(mg, "invoke", return_value={"text": "## Executive summary\n- ok", "endpoint":
                                                             "databricks-claude-opus-5-5", "note": "", "usage": {}}) as inv:
                r = self.client.post("/api/v1/finops/optimisation/report", json={"question": "biggest saving?"}).get_json()
            self.assertTrue(r["ai"])
            self.assertIn("biggest saving?", inv.call_args[0][1]["messages"][1]["content"])


if __name__ == "__main__":
    unittest.main()


class TestBillingFallback(unittest.TestCase):
    def test_sql_variants(self):
        q = ca.billing_sql("1", table="system.billing_by_principal.usage", priced=False, dbu_price=0.55)
        self.assertIn("FROM system.billing_by_principal.usage u", q)
        self.assertNotIn("list_prices", q)
        self.assertIn("SUM(CASE WHEN u.usage_unit = 'DBU' THEN u.usage_quantity ELSE 0 END) * 0.55", q)
        self.assertIn("HAVING", q)                                   # GB-only rows (networking) are not costed
        self.assertNotIn("HAVING", ca.billing_sql("1"))
        self.assertIn("usage_unit <> 'DBU'", ca.unpriced_units_sql("1", "system.billing_by_principal.usage"))
        self.assertIn("system.compute_by_principal.node_timeline", ca.utilization_sql("system.compute_by_principal.node_timeline"))
        with self.assertRaises(ValueError):
            ca.billing_sql("1", table="x; DROP TABLE y")

    @patch("routes.auth.get_current_user", return_value=USER)
    def test_route_falls_back_to_by_principal_unpriced(self, *_):
        import routes.finops as rf
        seen = []

        def rows(uc, sql, wh):
            seen.append(sql)
            if "system.billing.usage" in sql or "list_prices" in sql or "system.compute.node_timeline" in sql:
                raise RuntimeError("[INSUFFICIENT_PERMISSIONS] no USE SCHEMA")
            if "node_timeline" in sql:
                return [{"cluster_id": "c1", "cpu": 5, "mem": 10, "samples": 20}]
            return rows_for()

        class UC:
            def __init__(self, *a): pass
            def list_warehouses(self): return {"warehouses": [{"id": "w", "state": "RUNNING"}]}

        rf._CACHE.clear()
        with patch.object(rf, "_ctx", return_value=("https://adb-1.2.azuredatabricks.net", "t", "c", "s")), \
                patch.object(rf, "UnityCatalogExecutor", UC), patch.object(rf, "_rows", side_effect=rows), \
                patch.object(rf, "_clusters", return_value=[]), \
                patch.object(rf, "build_summary", side_effect=RuntimeError("n/a")):
            o = rf.build_optimisation(0, 0.5)
        self.assertEqual(o["source"], "system.billing_by_principal.usage (DBUs × $0.5/DBU estimate)")
        self.assertEqual(o["utilisation_source"], "system.compute_by_principal.node_timeline")
        self.assertTrue(any("billing_by_principal" in n for n in o["notes"]))
        self.assertFalse(any("not readable" in n and "utilisation" in n.lower() for n in o["notes"]))
        self.assertGreater(o["totals"]["cost_30d"], 0)

    def test_unknown_v1_path_is_404_not_a_loop(self):
        import app as flask_app
        with patch("routes.auth.get_current_user", return_value=USER):
            r = flask_app.app.test_client().post("/api/v1/no-such-endpoint", json={})
        self.assertEqual(r.status_code, 404)


class TestAlwaysOn(unittest.TestCase):
    def test_always_on_warehouse_endpoint_and_app(self):
        act = [{"rtype": "warehouse", "rid": "w1", "product": "SQL", "hours": 168, "days": 7, "cost": 910.0},
               {"rtype": "serving", "rid": "vs_ep", "product": "VECTOR_SEARCH", "hours": 168, "days": 7, "cost": 301.0},
               {"rtype": "app", "rid": "myapp", "product": "APPS", "hours": 160, "days": 7, "cost": 112.0},
               {"rtype": "warehouse", "rid": "w2", "product": "SQL", "hours": 30, "days": 7, "cost": 50.0}]
        whs = [{"id": "w1", "name": "Starter", "auto_stop_mins": 10}, {"id": "w2", "name": "BI", "auto_stop_mins": 10}]
        o = ca.resource_optimizer([], whs, [], {}, TODAY, 0, act, {"w1": "480 queries; top: 470× “SELECT ? FROM t” (app)"})
        by = {f["resource"]: f for f in o["findings"]}
        w = by["Starter"]
        self.assertIn("Always on", w["issue"])
        self.assertIn("kept awake by", w["evidence"])
        self.assertAlmostEqual(w["savings_month"], 910 * 30 / 7 * 0.5, delta=1)   # needed ~12 of 24 h
        self.assertEqual(w["severity"], "high")
        self.assertIn("Vector Search", by["vs_ep"]["resource_type"])
        self.assertIsNone(by["vs_ep"]["savings_month"])                          # can only be deleted, no % guess
        self.assertIn("myapp", by)
        self.assertNotIn("BI", by)                                               # 4 h/day is fine
        self.assertEqual(o["always_on"], 3)
        self.assertEqual(o["status"], "alert")

    def test_activity_sql(self):
        q = ca.activity_sql("1", "system.billing_by_principal.usage", False, 0.45)
        self.assertIn("date_trunc('HOUR', u.usage_start_time)", q)
        self.assertIn("usage_unit = 'DBU'", q)
        self.assertNotIn("list_prices", q)

    def test_waker_patterns_mask_literals(self):
        import routes.finops as rf

        class R:
            status_code = 200
            def json(self):
                return {"res": [{"query_text": "SELECT * FROM cfg WHERE id = 42 AND pw = 'secret'", "user_name": "app"}] * 5}

        with patch.object(rf.requests, "get", return_value=R()):
            w = rf._warehouse_wakers("https://h", "t", ["w1"])
        self.assertIn("30× ", w["w1"])
        self.assertNotIn("secret", w["w1"])
        self.assertNotIn("42", w["w1"])


    def test_waker_redacted_text_uses_type_error_and_cadence(self):
        import time as _t
        import routes.finops as rf
        now = int(_t.time() * 1000)
        qs = [{"query_text": "<REDACTED>", "statement_type": "SELECT", "user_name": "app@x", "status": "FAILED",
               "error_message": "[TABLE_OR_VIEW_NOT_FOUND] `c`.`s`.`wf_scheduler_config` at pos 14",
               "query_start_time_ms": now - 1000 - i * 60_000} for i in range(24 * 60 - 2)]

        def get(url, headers=None, params=None, timeout=None):
            lo = params["filter_by.query_start_time_range.start_time_ms"]
            hi = params["filter_by.query_start_time_range.end_time_ms"]

            class R:
                status_code = 200
                def json(self):
                    return {"res": [q for q in qs if lo <= q["query_start_time_ms"] < hi][:100]}
            return R()

        with patch.object(rf.requests, "get", side_effect=get):
            w = rf._warehouse_wakers("https://h", "t", ["w1"])["w1"]
        self.assertIn("SELECT statement (text hidden by Databricks)", w)
        self.assertIn("failing: [TABLE_OR_VIEW_NOT_FOUND]", w)
        self.assertIn("in 6 of 6 slices", w)
        self.assertIn("about every 60 s", w)
        self.assertNotIn(" 14", w)

class TestPeriod(unittest.TestCase):
    def test_period_summary_breakdown(self):
        rows = rows_for(days=20, extra_last_week=10.0)
        p = ca.period_summary(rows, TODAY - dt.timedelta(days=6), TODAY, TODAY, "last 7 days")
        self.assertEqual(p["days"], 7)
        self.assertEqual(len(p["daily"]), 7)
        want = sum(r["cost"] for r in rows if r["d"] >= (TODAY - dt.timedelta(days=6)).isoformat())
        self.assertAlmostEqual(p["cost"], round(want, 2), places=2)
        self.assertEqual({x["name"] for x in p["by_product"]}, {"JOBS", "SQL"})
        self.assertAlmostEqual(sum(x["share"] for x in p["by_product"]), 100, delta=0.2)
        self.assertTrue(p["includes_today"])
        o = ca.run_all(rows, [], [], {}, TODAY, 0, period=(TODAY - dt.timedelta(days=6), TODAY, "last 7 days"))
        self.assertEqual(o["totals"]["period_cost"], p["cost"])
        self.assertEqual(o["period"]["label"], "last 7 days")

    def test_window_resolution(self):
        import routes.finops as rf
        s, e, lab, hist = rf._opt_window({"kind": "preset", "days": 90}, TODAY)
        self.assertEqual((s, e, lab, hist), (TODAY - dt.timedelta(days=89), TODAY, "last 90 days", 90))
        s, e, lab, hist = rf._opt_window({"kind": "custom", "days": 0, "start": "2026-12-01", "end": "2027-02-01"}, TODAY)
        self.assertEqual((s.isoformat(), e, hist), ("2026-12-01", TODAY, 60))
        with patch.object(rf, "_migration_start", return_value=dt.date(2026, 11, 3)):
            s, e, lab, hist = rf._opt_window({"kind": "preset", "days": 0}, TODAY)
        self.assertEqual((s, lab), (dt.date(2026, 11, 3), "all time (migration to date)"))
        with patch.object(rf, "_migration_start", return_value=None):
            s, _, lab, hist = rf._opt_window({"kind": "preset", "days": 0}, TODAY)
        self.assertEqual(hist, ca.MAX_HISTORY_DAYS)
        self.assertIn("billing history", lab)

    @patch("routes.auth.get_current_user", return_value=USER)
    def test_route_passes_period(self, *_):
        import app as flask_app
        c = flask_app.app.test_client()
        with patch("routes.finops.build_optimisation", return_value={"agents": {}}) as b:
            c.get("/api/v1/finops/optimisation?days=7&dbu_price=0.5")
            self.assertEqual(b.call_args[0][2]["days"], 7)
            c.get("/api/v1/finops/optimisation?start=2026-12-01&end=2026-12-10")
            self.assertEqual(b.call_args[0][2]["start"], "2026-12-01")
            r = c.get("/api/v1/finops/optimisation?start=2026-12-01")
            self.assertEqual(r.status_code, 400)
