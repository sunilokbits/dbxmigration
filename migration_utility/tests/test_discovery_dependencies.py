"""Discovery dependency analysis: parsing, resolution, waves, cycles, routes and UI wiring."""
import os
import unittest
from pathlib import Path
from unittest.mock import patch

import discovery_agent as da
import dependency_analysis as dep

APP_DIR = Path(__file__).resolve().parent.parent


def _obj(name, typ, code):
    if typ == "table":
        return da.analyse_table_object(name, code)
    return da.analyse_sql_object(name, typ, code)


def _kinds(a, target):
    for d in a["depends_on"]:
        if d["name"] == target:
            return d["kinds"]
    return None


class TestExtractReferences(unittest.TestCase):
    def refs(self, code):
        return {(".".join(r["parts"]), r["kind"]) for r in dep.extract_references(code)}

    def test_reads_writes_calls(self):
        r = self.refs("""
            CREATE PROCEDURE dbo.usp_Load AS
            INSERT INTO [Sales].[Fact] (a) SELECT a FROM Sales.Src s JOIN dbo.Dim d ON d.k = s.k;
            UPDATE t SET x = 1 FROM dbo.Target t;
            DELETE FROM dbo.Old WHERE 1 = 0;
            EXEC dbo.usp_Audit @p = 1;
        """)
        self.assertIn(("Sales.Fact", "writes"), r)
        self.assertIn(("Sales.Src", "reads"), r)
        self.assertIn(("dbo.Dim", "reads"), r)
        self.assertIn(("dbo.Target", "writes"), r)      # alias t mapped back to its table
        self.assertIn(("dbo.Old", "writes"), r)
        self.assertNotIn(("dbo.Old", "reads"), r)       # DELETE FROM is not a read
        self.assertIn(("dbo.usp_Audit", "calls"), r)
        self.assertNotIn(("dbo.usp_Load", "uses_function"), r)  # own header is not a ref

    def test_ignores_comments_strings_temp_ctes_and_variables(self):
        r = self.refs("""
            -- SELECT * FROM dbo.InComment
            /* JOIN dbo.InBlock */
            WITH cte AS (SELECT 1 AS a FROM dbo.Real)
            SELECT 'FROM dbo.InString' FROM cte JOIN #tmp ON 1=1 JOIN @tv ON 1=1
            CROSS JOIN sys.objects
            WHERE EXTRACT(YEAR FROM order_date) = 2024
        """)
        names = {n for n, _ in r}
        self.assertIn("dbo.Real", names)
        for bad in ("dbo.InComment", "dbo.InBlock", "dbo.InString", "cte", "#tmp", "@tv",
                    "sys.objects", "order_date"):
            self.assertNotIn(bad, names)


class TestResolveDependencies(unittest.TestCase):
    def setUp(self):
        self.objs = [
            _obj("Sales.SalesOrderHeader", "table", "CREATE TABLE [Sales].[SalesOrderHeader] (id INT)"),
            _obj("Sales.SalesOrderDetail", "table",
                 "CREATE TABLE x (id INT, hid INT REFERENCES Sales.SalesOrderHeader(id))"),
            _obj("Person.Person", "table", "CREATE TABLE p (id INT)"),
            _obj("dbo.ufnGetPrice", "udf", "CREATE FUNCTION dbo.ufnGetPrice(@id INT) RETURNS MONEY AS BEGIN RETURN 1 END"),
            _obj("Sales.vOrders", "view",
                 "CREATE VIEW Sales.vOrders AS SELECT h.id, dbo.ufnGetPrice(h.id) AS p "
                 "FROM SalesOrderHeader h JOIN Sales.SalesOrderDetail d ON d.hid = h.id"),
            _obj("Sales.vOrderSummary", "view", "CREATE VIEW Sales.vOrderSummary AS SELECT COUNT(*) c FROM Sales.vOrders"),
            _obj("dbo.uspLoad", "stored_procedure",
                 "CREATE PROCEDURE dbo.uspLoad AS INSERT INTO Person.Person SELECT * FROM Sales.vOrderSummary; "
                 "EXEC dbo.uspLog; EXEC sp_executesql N'x'; SELECT * FROM OtherDb.dbo.Remote; SELECT * FROM dbo.Gone"),
            _obj("dbo.uspLog", "stored_procedure", "CREATE PROCEDURE dbo.uspLog AS EXEC dbo.uspLoad"),
        ]
        self.summary = dep.resolve_dependencies(self.objs)
        self.by = {a["name"]: a for a in self.objs}

    def test_schema_qualified_and_same_schema_bare_names_resolve(self):
        v = self.by["Sales.vOrders"]
        self.assertEqual(_kinds(v, "Sales.SalesOrderHeader"), ["reads"])   # bare name, same schema
        self.assertEqual(_kinds(v, "Sales.SalesOrderDetail"), ["reads"])
        self.assertEqual(_kinds(v, "dbo.ufnGetPrice"), ["uses_function"])

    def test_all_object_types_link(self):
        self.assertEqual(_kinds(self.by["Sales.vOrderSummary"], "Sales.vOrders"), ["reads"])   # view -> view
        load = self.by["dbo.uspLoad"]
        self.assertEqual(_kinds(load, "Person.Person"), ["writes"])
        self.assertEqual(_kinds(load, "dbo.uspLog"), ["calls"])                              # proc -> proc
        self.assertEqual(_kinds(self.by["Sales.SalesOrderDetail"], "Sales.SalesOrderHeader"), ["foreign_key"])

    def test_used_by_and_blast_radius(self):
        hdr = self.by["Sales.SalesOrderHeader"]
        self.assertEqual({u["name"] for u in hdr["used_by"]}, {"Sales.vOrders", "Sales.SalesOrderDetail"})
        # detail, vOrders, vOrderSummary, uspLoad, uspLog all depend on it (directly or not)
        self.assertEqual(hdr["impact_count"], 5)

    def test_missing_external_and_system_refs(self):
        load = self.by["dbo.uspLoad"]
        self.assertEqual([m["name"] for m in load["missing_refs"]], ["dbo.Gone"])
        self.assertEqual([e["name"] for e in load["external_refs"]], ["OtherDb.dbo.Remote"])
        self.assertNotIn("sp_executesql", str(load["missing_refs"]))

    def test_cycles_share_a_wave_after_their_dependencies(self):
        self.assertEqual(self.summary["cycles"], [["dbo.uspLoad", "dbo.uspLog"]])
        load, log = self.by["dbo.uspLoad"], self.by["dbo.uspLog"]
        self.assertTrue(load["in_cycle"] and log["in_cycle"])
        self.assertEqual(load["migration_wave"], log["migration_wave"])
        w = {n: a["migration_wave"] for n, a in self.by.items()}
        self.assertEqual(w["Sales.SalesOrderHeader"], 1)
        self.assertLess(w["Sales.SalesOrderHeader"], w["Sales.SalesOrderDetail"])
        self.assertLess(w["Sales.SalesOrderDetail"], w["Sales.vOrders"])
        self.assertLess(w["Sales.vOrders"], w["Sales.vOrderSummary"])
        self.assertLess(w["Sales.vOrderSummary"], w["dbo.uspLoad"])

    def test_summary(self):
        s = self.summary
        self.assertEqual(s["edge_count"], sum(len(a["depends_on"]) for a in self.objs))
        self.assertEqual(sum(w["count"] for w in s["waves"]), len(self.objs))
        self.assertEqual(s["hubs"][0]["name"], "Sales.SalesOrderHeader")
        self.assertEqual(s["unused_tables"], [])

    def test_graph_and_csv_use_resolved_edges(self):
        g = da.build_dependency_graph(self.objs)
        self.assertIn({"source": "Sales.vOrders", "target": "Sales.SalesOrderHeader",
                       "type": "reads", "kinds": ["reads"]}, g["edges"])
        csv = dep.dependency_csv(self.objs)
        self.assertIn("Sales.vOrders,view,Sales.SalesOrderHeader,table,Reads", csv)
        self.assertIn("dbo.uspLoad,stored_procedure,dbo.Gone,not found", csv)
        self.assertIn("dbo.uspLoad,stored_procedure,dbo.uspLog,stored_procedure,Executes", csv)


class TestLiveCatalogDependencies(unittest.TestCase):
    def test_live_deps_and_foreign_keys(self):
        tbl = _obj("Sales.Header", "table", "CREATE TABLE h (id INT)")
        child = _obj("Sales.Detail", "table", "CREATE TABLE d (id INT)")
        child["fk_references"] = ["Sales.Header"]
        proc = _obj("dbo.usp", "stored_procedure", "CREATE PROCEDURE dbo.usp AS EXEC('dynamic')")
        proc["live_dependencies"] = [
            {"server": "", "database": "", "schema": "Sales", "name": "Header", "type": "U", "exists": None},
            {"server": "", "database": "", "schema": "dbo", "name": "Dropped", "type": "", "exists": False},
            {"server": "", "database": "Archive", "schema": "dbo", "name": "Old", "type": "", "exists": None},
        ]
        dep.resolve_dependencies([tbl, child, proc])
        self.assertEqual(_kinds(child, "Sales.Header"), ["foreign_key"])
        self.assertEqual(_kinds(proc, "Sales.Header"), ["reads"])
        self.assertEqual(proc["missing_refs"], [{"name": "dbo.Dropped", "status": "broken"}])
        self.assertEqual(proc["external_refs"], [{"name": "Archive.dbo.Old", "kind": "cross-database"}])


class TestDemoInventory(unittest.TestCase):
    def test_demo_objects_get_dependencies(self):
        objs = da.scan_static_objects()
        s = dep.resolve_dependencies(objs)
        by = {a["name"]: a for a in objs}
        self.assertEqual(_kinds(by["Orders"], "Customers"), ["foreign_key"])
        self.assertEqual(_kinds(by["VW_CustomerOrderSummary"], "Orders"), ["reads"])
        self.assertGreater(s["edge_count"], 5)
        self.assertIn("CREATE TABLE", by["Orders"]["code"])   # tables keep their DDL


class TestRoutes(unittest.TestCase):
    def setUp(self):
        import app as flask_app
        self.client = flask_app.app.test_client()
        user = {"email": "dev@test.com", "role": "Developer", "display_name": "D"}
        self.p = patch("routes.auth.get_current_user", return_value=user)
        self.p.start()

    def tearDown(self):
        self.p.stop()

    def test_scan_returns_dependencies_and_exports(self):
        with patch("routes.discovery._save_cache"):
            d = self.client.post("/api/v1/discovery/scan", json={"source": "static"}).get_json()
        self.assertTrue(d["success"], d)
        rep = d["report"]
        self.assertGreater(rep["dependency_summary"]["edge_count"], 0)
        obj = rep["objects"][0]
        for k in ("depends_on", "used_by", "migration_wave", "impact_count", "missing_refs", "in_cycle"):
            self.assertIn(k, obj)
        self.assertTrue(rep["dependency_graph"]["edges"])

        r = self.client.get("/api/v1/discovery/export/dependencies")
        self.assertEqual(r.status_code, 200)
        self.assertIn("Depends On", r.get_data(as_text=True))
        bom = self.client.get("/api/v1/discovery/export/bom").get_data(as_text=True)
        self.assertIn("Migration Wave", bom.splitlines()[0])
        html = self.client.get("/api/v1/discovery/export/html").get_data(as_text=True)
        self.assertIn("Dependencies &amp; Migration Waves", html)


class TestUiWiring(unittest.TestCase):
    def test_page_has_matrix_and_column(self):
        html = (APP_DIR / "templates" / "index.html").read_text(encoding="utf-8")
        for needle in ('id="depMatrix"', 'id="depWaves"', 'id="depInsights"', 'id="discFilterDeps"',
                       ">Dependencies</th>", "/static/discovery-deps.js"):
            self.assertIn(needle, html)
        js = (APP_DIR / "static" / "discovery-deps.js").read_text(encoding="utf-8")
        self.assertNotRegex(js, r"onclick=\"[^\"]*\$\{")   # names go through data-dn, not inline JS
        disc = (APP_DIR / "static" / "discovery.js").read_text(encoding="utf-8")
        self.assertIn("_discRenderDeps();", disc)
        self.assertIn("<td>${_discDepCell(a)}</td>", disc)


if __name__ == "__main__":
    unittest.main()


class _FakeCursor:
    """Answers the scanner's queries by keyword; records them."""

    def __init__(self, answers):
        self.answers, self.sql, self.description, self._rows = answers, [], None, []

    def execute(self, sql, *a):
        self.sql.append(sql)
        for key, (desc, rows) in self.answers.items():
            if key in sql:
                self.description, self._rows = desc, rows
                return
        self.description, self._rows = None, []

    def fetchall(self):
        return self._rows


class _FakeConn:
    def __init__(self, cur):
        self.cur = cur

    def cursor(self):
        return self.cur

    def close(self):
        pass


class TestWarehouseTables(unittest.TestCase):
    def test_snowflake_tables_get_columns_rows_score_and_fks(self):
        import sys, types
        cols = [("ECOM", "ORDERS", "ID", "NUMBER", "NO", None, "YES"),
                ("ECOM", "ORDERS", "CUSTOMER_ID", "NUMBER", "YES", None, "NO"),
                ("ECOM", "ORDERS", "NOTE", "TEXT", "YES", None, "NO"),
                ("ECOM", "ORDERS", "PAYLOAD", "VARIANT", "YES", None, "NO")] + \
               [("ECOM", "ORDERS", f"C{i}", "NUMBER", "YES", None, "NO") for i in range(20)] + \
               [("ECOM", "CUSTOMERS", "ID", "NUMBER", "NO", None, "NO")]
        cur = _FakeCursor({
            "INFORMATION_SCHEMA.TABLES": (None, [("ECOM", "ORDERS", 25_000_000), ("ECOM", "CUSTOMERS", 900)]),
            "INFORMATION_SCHEMA.COLUMNS": (None, cols),
            "INFORMATION_SCHEMA.VIEWS": (None, [("ECOM", "V_ORDERS",
                                                 "create view ECOM.V_ORDERS as select * from SALES_DB.ECOM.ORDERS")]),
            "SHOW IMPORTED KEYS": ([("pk_schema_name",), ("pk_table_name",), ("fk_schema_name",), ("fk_table_name",)],
                                   [("ECOM", "CUSTOMERS", "ECOM", "ORDERS")]),
        })
        fake = types.SimpleNamespace(get_snowflake_connection=lambda **kw: _FakeConn(cur))
        with patch.dict(sys.modules, {"snowflake_connector": fake}):
            objs = da._scan_live_snowflake({"account": "a", "username": "u", "database": "SALES_DB"}, "pw")
        dep.resolve_dependencies(objs)
        by = {a["name"]: a for a in objs}
        o = by["ECOM.ORDERS"]
        self.assertEqual(o["column_count"], 24)
        self.assertEqual(o["row_count"], 25_000_000)
        self.assertGreater(o["line_count"], 20)
        self.assertGreater(o["complexity_score"], 0)
        self.assertTrue(any("VARIANT" in f for f in o["unsupported_flags"]))
        self.assertFalse(any(f.startswith("TEXT") for f in o["unsupported_flags"]))   # Snowflake TEXT is VARCHAR
        self.assertEqual(_kinds(o, "ECOM.CUSTOMERS"), ["foreign_key"])
        self.assertEqual(_kinds(by["ECOM.V_ORDERS"], "ECOM.ORDERS"), ["reads"])        # DB.SCHEMA.TABLE resolves
        self.assertEqual(by["ECOM.V_ORDERS"]["external_refs"], [])

    def test_redshift_types_not_flagged_as_rowversion(self):
        ddl = da._ddl_from_columns("s.t", [("ts", "timestamp without time zone", "YES", None, False),
                                           ("n", "text", "YES", None, False)])
        a = da.analyse_table_object("s.t", ddl, column_count=2, row_count=10)
        self.assertEqual(a["unsupported_flags"], [])


class TestGraphAndPipelineUi(unittest.TestCase):
    def test_graph_fits_the_box(self):
        js = (APP_DIR / "static" / "discovery.js").read_text(encoding="utf-8")
        self.assertIn("d3.zoom()", js)
        self.assertNotIn("260 + n * 90", js)       # old per-object canvas size
        self.assertIn("fit(0);", js)

    def test_pipeline_bulk_rerun_and_shift_select(self):
        html = (APP_DIR / "templates" / "index.html").read_text(encoding="utf-8")
        self.assertIn('id="btnRerunSelectedGroups"', html)
        self.assertIn("wfSelectFailedGroups()", html)
        js = (APP_DIR / "static" / "main.js").read_text(encoding="utf-8")
        self.assertIn("async function wfRerunSelectedGroups()", js)
        self.assertIn("'/rerun'", js)
        self.assertIn("['wfGrpChk','wfJobChk']", js)
        self.assertIn("e.shiftKey", js)
