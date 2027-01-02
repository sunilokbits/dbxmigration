"""Oracle and Teradata as source systems, end to end.

Every network call is mocked: fake python-oracledb / teradatasql modules are put
in sys.modules and fake connections answer catalogue queries by pattern, so CI
runs without source databases or the drivers installed.
"""

import os
import re
import sys
import types
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import notebook_validator as nv
import rdbms_client as rc
import source_registry as reg
import sql_dialects as sd


# ── fakes ────────────────────────────────────────────────────────────────────

class FakeVar:
    def __init__(self, typ, value=None):
        self.typ, self.value = typ, value

    def getvalue(self):
        return self.value


class FakeCursor:
    """Answers execute() from a list of (regex, (description, rows)) routes."""

    def __init__(self, conn):
        self.conn = conn
        self.description = None
        self._rows = []
        self._sets = []

    def execute(self, sql, params=None):
        self.conn.executed.append((sql, params))
        for rx, result in self.conn.routes:
            if re.search(rx, sql, re.I | re.S):
                if isinstance(result, Exception):
                    raise result
                if callable(result):
                    result = result(sql, params)
                sets = result if isinstance(result, list) and result and isinstance(result[0], tuple) \
                    and len(result[0]) == 2 and isinstance(result[0][1], list) else [result]
                self._sets = list(sets)
                self._next()
                return self
        self.description, self._rows, self._sets = None, [], []
        return self

    def _next(self):
        if not self._sets:
            self.description, self._rows = None, []
            return False
        desc, rows = self._sets.pop(0)
        self.description = [(c,) for c in desc] if desc else None
        self._rows = list(rows)
        return True

    def nextset(self):
        return self._next() or None

    def fetchall(self):
        r, self._rows = self._rows, []
        return r

    def fetchone(self):
        return self._rows.pop(0) if self._rows else None

    def fetchmany(self, n):
        r, self._rows = self._rows[:n], self._rows[n:]
        return r

    def var(self, typ):
        v = FakeVar(typ, self.conn.out_values.get(typ))
        self.conn.vars.append(v)
        return v

    def getimplicitresults(self):
        return self.conn.implicit

    def close(self):
        pass


class FakeConn:
    def __init__(self, routes=None):
        self.routes = routes or []
        self.executed = []
        self.vars = []
        self.out_values = {}
        self.implicit = []
        self.closed = self.rolled_back = False
        self.call_timeout = None

    def cursor(self):
        return FakeCursor(self)

    def rollback(self):
        self.rolled_back = True

    def close(self):
        self.closed = True


def fake_oracledb(conn=None, error=None):
    mod = types.ModuleType("oracledb")
    mod.DB_TYPE_CURSOR = "CURSOR"

    def connect(**kw):
        mod.last_kwargs = kw
        if error:
            raise error
        return conn
    mod.connect = connect
    return mod


def fake_teradatasql(conn=None, error=None):
    mod = types.ModuleType("teradatasql")

    def connect(**kw):
        mod.last_kwargs = kw
        if error:
            raise error
        return conn
    mod.connect = connect
    return mod


PKG_BODY = """PACKAGE BODY pay_pkg AS
  g_rate CONSTANT NUMBER := 0.1;
  FUNCTION helper(p NUMBER) RETURN NUMBER;
  PROCEDURE raise_all(p_dept IN NUMBER) IS
    PROCEDURE log_it IS
    BEGIN
      NULL;
    END log_it;
  BEGIN
    UPDATE emp SET sal = sal * (1 + g_rate) WHERE dept = p_dept;
    log_it;
  END raise_all;
  FUNCTION helper(p NUMBER) RETURN NUMBER IS
  BEGIN
    RETURN p * 2;
  END helper;
END pay_pkg;
"""


def oracle_catalog_routes():
    return [
        (r"FROM all_source", (("OWNER", "NAME", "TYPE", "TEXT"), [
            ("HR", "GET_EMP", "PROCEDURE", "PROCEDURE get_emp(p_id IN NUMBER, p_rc OUT SYS_REFCURSOR) IS\n"),
            ("HR", "GET_EMP", "PROCEDURE", "BEGIN\n OPEN p_rc FOR SELECT * FROM hr.emp WHERE id = p_id;\nEND;\n"),
            ("HR", "F_TAX", "FUNCTION", "FUNCTION f_tax(a NUMBER) RETURN NUMBER IS BEGIN RETURN a * 0.2; END;"),
            ("HR", "PAY_PKG", "PACKAGE BODY", PKG_BODY),
        ])),
        (r"FROM all_views", (("OWNER", "VIEW_NAME", "TEXT"), [("HR", "V_EMP", "SELECT id, name FROM hr.emp")])),
        (r"FROM all_tables", (("OWNER", "TABLE_NAME", "NUM_ROWS", "C"), [("HR", "EMP", 120, 3), ("HR", "DEPT", None, 2)])),
        (r"FROM all_tab_columns", (("O", "T", "C", "DT", "L", "P", "S", "N", "ID"), [
            ("HR", "EMP", "ID", "NUMBER", 22, 10, 0, "N", 1),
            ("HR", "EMP", "NAME", "VARCHAR2", 100, None, None, "Y", 2),
            ("HR", "EMP", "HIRED", "DATE", 7, None, None, "Y", 3),
            ("HR", "DEPT", "ID", "NUMBER", 22, None, None, "N", 1),
        ])),
        (r"FROM all_dependencies", (("O", "N", "T", "RO", "RN", "RT", "RL"), [
            ("HR", "V_EMP", "VIEW", "HR", "EMP", "TABLE", None),
            ("HR", "PAY_PKG", "PACKAGE BODY", "HR", "F_TAX", "FUNCTION", None),
        ])),
        (r"FROM all_constraints", (("O", "T", "PO", "PT"), [("HR", "EMP", "HR", "DEPT")])),
        (r"FROM all_users", (("USERNAME",), [("HR",), ("SALES",)])),
        (r"v\$version", (("BANNER",), [("Oracle Database 19c Enterprise Edition",)])),
    ]


def teradata_catalog_routes():
    return [
        (r"FROM DBC\.TablesV\s+WHERE TableKind IN \('V'", (("D", "N", "K", "R"), [
            ("SALES", "V_ORD", "V", "REPLACE VIEW SALES.V_ORD AS SEL * FROM SALES.ORDERS;"),
            ("SALES", "TOP_CUST", "M", None),
            ("SALES", "SP_LOAD", "P", None),
        ])),
        (r"SHOW MACRO", (("T",), [("CREATE MACRO SALES.TOP_CUST (p_region VARCHAR(10)) AS (SEL 1;);",)])),
        (r"SHOW PROCEDURE", (("T",), [("CREATE PROCEDURE SALES.SP_LOAD () BEGIN DEL FROM SALES.STG; END;",)])),
        (r"SHOW VIEW", RuntimeError("no access")),
        (r"FROM DBC\.TablesV t", (("D", "T", "C"), [("SALES", "ORDERS", 2), ("SALES", "CUST", 1)])),
        (r"TableStatsV", (("D", "T", "R"), [("SALES", "ORDERS", 5000)])),
        (r"FROM DBC\.ColumnsV c", (("D", "T", "C", "TY", "L", "P", "S", "N", "ID"), [
            ("SALES", "ORDERS", "ORDER_ID", "I", 4, None, None, "N", 1),
            ("SALES", "ORDERS", "AMT", "D", 8, 18, 2, "Y", 2),
            ("SALES", "CUST", "NAME", "CV", 60, None, None, "Y", 1),
        ])),
        (r"All_RI_ChildrenV", (("CD", "CT", "PD", "PT"), [("SALES", "ORDERS", "SALES", "CUST")])),
        (r"DBC\.DatabasesV", (("D",), [("SALES",), ("FINANCE",)])),
        (r"DBCInfoV", (("V",), [("17.20.03.09",)])),
    ]


# ── registry ─────────────────────────────────────────────────────────────────

class TestRegistry(unittest.TestCase):
    def test_builtin_with_own_secret_and_connector(self):
        for st, key in (("oracle", "source-oracle-password"), ("teradata", "source-teradata-password")):
            self.assertEqual(reg.connector_type({"source_type": st}), st)
            self.assertEqual(reg.secret_key(st), key)
            self.assertEqual(reg.readiness(st), "ready")
            self.assertTrue(reg.can_extract({"source_type": st})[0])
            self.assertIn(key, reg.all_secret_keys())
        keys = {s["key"]: s for s in reg.client_payload()["sources"]}
        self.assertEqual(keys["oracle"]["label"], "Oracle")
        self.assertEqual(keys["teradata"]["category"], "database")

    def test_secrets_whitelist_and_lookup(self):
        import secrets_helper
        from routes.settings import ALLOWED_SECRET_KEYS
        self.assertEqual(secrets_helper.source_secret_key("oracle"), "source-oracle-password")
        self.assertEqual(secrets_helper.source_secret_key("teradata"), "source-teradata-password")
        self.assertIn("source-oracle-password", ALLOWED_SECRET_KEYS)
        self.assertIn("source-teradata-password", ALLOWED_SECRET_KEYS)

    def test_enterprise_jdbc_engine(self):
        self.assertEqual(reg.connector_type({"source_type": "arkieva", "engine": "teradata"}), "teradata")

    def test_source_dialects(self):
        self.assertEqual(sd.from_source_type("oracle"), "oracle")
        self.assertEqual(sd.from_source_type("teradata"), "teradata")


# ── pure helpers ─────────────────────────────────────────────────────────────

class TestHelpers(unittest.TestCase):
    def test_bind_style(self):
        self.assertEqual(rc.bind_style("oracle", "SELECT f(?, ?) FROM DUAL WHERE x = '?'"),
                         "SELECT f(:1, :2) FROM DUAL WHERE x = '?'")
        self.assertEqual(rc.bind_style("teradata", "CALL p(?, ?)"), "CALL p(?, ?)")
        with self.assertRaises(rc.UnsupportedSourceError):
            rc.bind_style("mysql", "x")

    def test_row_limits(self):
        self.assertEqual(rc.limit_rows("oracle", "SELECT * FROM v;", 5),
                         "SELECT * FROM (SELECT * FROM v) FETCH FIRST 5 ROWS ONLY")
        self.assertEqual(rc.limit_rows("teradata", "SELECT * FROM v", 5), "SELECT TOP 5 * FROM v")
        self.assertEqual(rc.limit_rows("teradata", "SELECT DISTINCT a FROM v", 3), "SELECT DISTINCT TOP 3 a FROM v")
        self.assertEqual(rc.limit_rows("teradata", "SELECT TOP 9 a FROM v", 3),
                         "SELECT TOP 3 * FROM (SELECT TOP 9 a FROM v) AS t")
        self.assertTrue(rc.probe_query("oracle", "c", "s.t").endswith("FETCH FIRST 1 ROWS ONLY"))
        self.assertTrue(rc.probe_query("teradata", "c", "s.t").startswith("SELECT TOP 1 c AS v"))

    def test_addresses_and_jdbc(self):
        self.assertEqual(rc.split_host_port("db:1522", "oracle"), ("db", 1522))
        self.assertEqual(rc.split_host_port("td", "teradata"), ("td", 1025))
        self.assertEqual(rc.oracle_dsn("db", "ORCL"), "db:1521/ORCL")
        self.assertEqual(rc.oracle_dsn("db:1522/PDB1", ""), "db:1522/PDB1")
        self.assertEqual(rc.jdbc_url("oracle", "db", "ORCL"), "jdbc:oracle:thin:@//db:1521/ORCL")
        self.assertEqual(rc.jdbc_url("oracle", "db:1600/SVC"), "jdbc:oracle:thin:@//db:1600/SVC")
        self.assertEqual(rc.jdbc_url("oracle", "(DESCRIPTION=(x))"), "jdbc:oracle:thin:@(DESCRIPTION=(x))")
        # TLS listeners: explicit tcps:// prefix, or port 2484 by convention
        self.assertEqual(rc.oracle_dsn("db.example.com:2484", "SVC"), "tcps://db.example.com:2484/SVC")
        self.assertEqual(rc.oracle_dsn("tcps://db:1522", "SVC"), "tcps://db:1522/SVC")
        self.assertEqual(rc.oracle_dsn("tcps://db:1522/PDB", ""), "tcps://db:1522/PDB")
        self.assertEqual(rc.oracle_dsn("tcp://db:2484/PDB", ""), "db:2484/PDB")
        self.assertEqual(rc.jdbc_url("oracle", "db:2484", "SVC"), "jdbc:oracle:thin:@tcps://db:2484/SVC")
        self.assertEqual(rc.jdbc_url("oracle", "tcps://db/SVC"), "jdbc:oracle:thin:@tcps://db:1521/SVC")
        self.assertFalse(rc.oracle_has_service("tcps://db:2484", ""))
        self.assertTrue(rc.oracle_has_service("tcps://db:2484/SVC", ""))
        self.assertIn("TCPS", rc._hint("oracle", "DPY-6005: ... DPY-4011: the database or network closed the "
                                                 "connection [Errno 104] Connection reset by peer"))
        self.assertEqual(rc.jdbc_url("teradata", "td:1030", "SALES", logmech="LDAP"),
                         "jdbc:teradata://td/DBS_PORT=1030,CHARSET=UTF8,DATABASE=SALES,LOGMECH=LDAP")
        o = rc.jdbc_options("oracle", {"server": "db", "database": "ORCL", "username": "u"})
        self.assertEqual(o["driver"], "oracle.jdbc.OracleDriver")
        self.assertEqual(o["password"], "<password>")
        self.assertIn("NLS_DATE_FORMAT", o["sessionInitStatement"])
        t = rc.jdbc_options("teradata", {"server": "td", "username": "u"})
        self.assertEqual(t["driver"], "com.teradata.jdbc.TeraDriver")

    def test_job_cluster_follows_cloud(self):
        self.assertEqual(rc.job_cluster_spec("https://adb-1.azuredatabricks.net")["node_type_id"], "Standard_D4ds_v5")
        self.assertEqual(rc.job_cluster_spec("https://1.gcp.databricks.com")["node_type_id"], "n2-standard-4")
        spec = rc.job_cluster_spec("https://x.cloud.databricks.com", node_type="i3.xlarge", spark_version="16.4.x-scala2.12")
        self.assertEqual((spec["node_type_id"], spec["spark_version"], spec["num_workers"]),
                         ("i3.xlarge", "16.4.x-scala2.12", 0))
        self.assertIn("ojdbc8", rc.maven_library("oracle")["maven"]["coordinates"])
        self.assertIn("terajdbc", rc.maven_library("teradata")["maven"]["coordinates"])

    def test_package_members_split(self):
        members = rc.split_oracle_package("HR", "PAY_PKG", PKG_BODY)
        self.assertEqual([m["name"] for m in members], ["HR.PAY_PKG.raise_all", "HR.PAY_PKG.helper"])
        self.assertEqual([m["kind"] for m in members], ["stored_procedure", "udf"])
        raise_all = members[0]["code"]
        self.assertIn("CREATE OR REPLACE PROCEDURE raise_all", raise_all)
        self.assertIn("PROCEDURE log_it IS", raise_all)          # local subprogram stays inside
        self.assertIn("g_rate CONSTANT", raise_all)              # package state noted
        self.assertNotIn("END pay_pkg", members[1]["code"])
        self.assertEqual(rc.split_oracle_package("HR", "P", "no members here"), [])


# ── connections ──────────────────────────────────────────────────────────────

class TestConnections(unittest.TestCase):
    def test_oracle_thin_connect(self):
        conn = FakeConn(oracle_catalog_routes())
        mod = fake_oracledb(conn)
        with mock.patch.dict(sys.modules, {"oracledb": mod}):
            c = rc.get_connection("oracle", "db:1522", "scott", "pw", database="PDB1", timeout=7, query_timeout=30)
        self.assertIs(c, conn)
        self.assertEqual(mod.last_kwargs["dsn"], "db:1522/PDB1")
        self.assertEqual(mod.last_kwargs["tcp_connect_timeout"], 7.0)
        self.assertEqual(conn.call_timeout, 30000)

    def test_oracle_needs_service_name(self):
        with self.assertRaises(ValueError):
            rc.get_connection("oracle", "db", "u", "p")

    def test_teradata_connect(self):
        conn = FakeConn()
        mod = fake_teradatasql(conn)
        with mock.patch.dict(sys.modules, {"teradatasql": mod}):
            rc.get_connection("teradata", "td:1030", "u", "p", database="SALES", timeout=5, query_timeout=60,
                              logmech="LDAP")
        kw = mod.last_kwargs
        self.assertEqual((kw["host"], kw["dbs_port"], kw["database"], kw["connect_timeout"],
                          kw["request_timeout"], kw["logmech"]), ("td", "1030", "SALES", "5000", "60", "LDAP"))

    def test_test_connection_success_and_hint(self):
        conn = FakeConn(oracle_catalog_routes())
        with mock.patch.dict(sys.modules, {"oracledb": fake_oracledb(conn)}):
            r = rc.test_connection("oracle", "db", "u", "p", database="ORCL")
        self.assertTrue(r["success"])
        self.assertIn("19c", r["server_version"])
        self.assertTrue(conn.closed)
        with mock.patch.dict(sys.modules, {"oracledb": fake_oracledb(error=Exception("ORA-01017: invalid username/password"))}):
            r = rc.test_connection("oracle", "db", "u", "p", database="ORCL")
        self.assertFalse(r["success"])
        self.assertIn("rejected by Oracle", r["error"])
        td = FakeConn(teradata_catalog_routes())
        with mock.patch.dict(sys.modules, {"teradatasql": fake_teradatasql(td)}):
            r = rc.test_connection("teradata", "td", "u", "p")
        self.assertEqual(r["server_version"], "Teradata 17.20.03.09")


# ── catalogue ────────────────────────────────────────────────────────────────

class TestCatalogue(unittest.TestCase):
    def test_oracle_catalogue(self):
        conn = FakeConn(oracle_catalog_routes())
        self.assertEqual(rc.list_schemas("oracle", conn), ["HR", "SALES"])
        tables = rc.list_tables("oracle", conn, "HR")
        self.assertEqual(tables[0], {"schema": "HR", "table": "EMP", "full_name": "HR.EMP",
                                     "row_estimate": 120, "col_count": 3})
        self.assertEqual(tables[1]["row_estimate"], 0)
        self.assertIn("t.owner = 'HR'", conn.executed[-1][0])
        cols = rc.table_columns("oracle", conn, schema="HR", table="EMP")
        emp = cols["hr.emp"]
        self.assertEqual([c["data_type"] for c in emp[:2]], ["NUMBER(10,0)", "VARCHAR2(100)"])
        self.assertTrue(emp[0]["numeric"])
        self.assertFalse(emp[0]["is_nullable"])
        self.assertEqual(conn.executed[-1][1], ["HR", "EMP"])         # bound, not formatted
        objs = rc.code_objects("oracle", conn)
        names = {(k, n) for k, n, _ in objs}
        self.assertIn(("stored_procedure", "HR.GET_EMP"), names)
        self.assertIn(("udf", "HR.F_TAX"), names)
        self.assertIn(("stored_procedure", "HR.PAY_PKG.raise_all"), names)
        self.assertIn(("view", "HR.V_EMP"), names)
        code = dict(((n, c) for _, n, c in objs))["HR.GET_EMP"]
        self.assertTrue(code.startswith("CREATE OR REPLACE PROCEDURE get_emp"))
        deps = rc.dependencies("oracle", conn)
        self.assertEqual(deps["hr.pay_pkg"][0]["type"], "FN")
        self.assertEqual(rc.foreign_keys("oracle", conn), {"hr.emp": ["HR.DEPT"]})
        # system schemas are excluded when no schema is picked
        rc.list_tables("oracle", conn)
        self.assertIn("NOT IN ('SYS'", conn.executed[-1][0])

    def test_teradata_catalogue(self):
        conn = FakeConn(teradata_catalog_routes())
        self.assertEqual(rc.list_schemas("teradata", conn), ["SALES", "FINANCE"])
        tables = rc.list_tables("teradata", conn, default_db="SALES")
        self.assertEqual([(t["full_name"], t["row_estimate"]) for t in tables],
                         [("SALES.ORDERS", 5000), ("SALES.CUST", 0)])
        cols = rc.table_columns("teradata", conn, schema_filter="SALES")
        self.assertEqual([c["data_type"] for c in cols["sales.orders"]], ["INTEGER", "DECIMAL(18,2)"])
        self.assertEqual(cols["sales.cust"][0]["data_type"], "VARCHAR(60)")
        objs = {n: (k, c) for k, n, c in rc.code_objects("teradata", conn, default_db="SALES")}
        self.assertEqual(objs["SALES.V_ORD"][0], "view")                       # SHOW failed -> RequestText
        self.assertIn("SEL * FROM SALES.ORDERS", objs["SALES.V_ORD"][1])
        self.assertEqual(objs["SALES.TOP_CUST"][0], "stored_procedure")        # macro
        self.assertIn("CREATE MACRO", objs["SALES.TOP_CUST"][1])
        self.assertEqual(rc.dependencies("teradata", conn), {})
        self.assertEqual(rc.foreign_keys("teradata", conn, "SALES"), {"sales.orders": ["SALES.CUST"]})

    def test_load_objects_grouped(self):
        conn = FakeConn(oracle_catalog_routes())
        with mock.patch.dict(sys.modules, {"oracledb": fake_oracledb(conn)}):
            r = rc.load_objects("oracle", "db", "u", "p", database="ORCL", schema_filter="HR")
        self.assertTrue(r["success"])
        self.assertEqual(r["total"], 5)          # 2 stand-alone, 2 package members, 1 view
        self.assertEqual({o["name"] for o in r["grouped"]["udf"]}, {"F_TAX", "helper"})
        self.assertTrue(all(o["source_type"] == "oracle" for o in r["grouped"]["view"]))
        self.assertTrue(conn.closed)


# ── discovery / profiling / schema compare ───────────────────────────────────

class TestDiscovery(unittest.TestCase):
    def test_live_scan_oracle(self):
        import discovery_agent as da
        conn = FakeConn(oracle_catalog_routes())
        with mock.patch.dict(sys.modules, {"oracledb": fake_oracledb(conn)}), \
                mock.patch("config_cache.get_source_password", return_value="pw"):
            res = da.scan_live_source({"source_type": "oracle", "server": "db", "database": "ORCL",
                                       "username": "hr"}, schema_filter="HR")
        by = {a["name"]: a for a in res}
        self.assertEqual(by["HR.EMP"]["object_type"], "table")
        self.assertEqual(by["HR.EMP"]["row_count"], 120)
        self.assertEqual(by["HR.EMP"]["fk_references"], ["HR.DEPT"])
        self.assertIn("[HIRED] DATE", by["HR.EMP"]["code"])
        self.assertEqual(by["HR.PAY_PKG.raise_all"]["live_dependencies"][0]["name"], "F_TAX")
        self.assertEqual(by["HR.V_EMP"]["object_type"], "view")
        import dependency_analysis as dep
        dep.resolve_dependencies(res)
        self.assertIn("HR.DEPT", [d["name"] for d in by["HR.EMP"]["depends_on"]])

    def test_live_scan_teradata_uses_default_database(self):
        import discovery_agent as da
        conn = FakeConn(teradata_catalog_routes())
        with mock.patch.dict(sys.modules, {"teradatasql": fake_teradatasql(conn)}), \
                mock.patch("config_cache.get_source_password", return_value="pw"):
            res = da.scan_live_source({"source_type": "teradata", "server": "td", "database": "SALES",
                                       "username": "u"})
        self.assertIn("SALES.ORDERS", {a["name"] for a in res})
        self.assertTrue(any("DatabaseName = 'SALES'" in sql for sql, _ in conn.executed))

    def test_profile_and_table_list(self):
        import data_profiler as dp
        conn = FakeConn(teradata_catalog_routes() + [(r"SELECT COUNT\(\*\) FROM \"SALES\"", (("C",), [(42,)]))])
        with mock.patch.dict(sys.modules, {"teradatasql": fake_teradatasql(conn)}), \
                mock.patch("security.stored_source_password_for", return_value="pw"):
            cfg = {"source_type": "teradata", "server": "td", "database": "SALES", "username": "u", "password": "x"}
            tables = dp.list_profilable_tables(cfg, mode="live")
            prof = dp.profile_table_live(cfg, "ORDERS")               # schema "dbo" -> default database
        self.assertEqual(tables[0]["full_name"], "SALES.ORDERS")
        self.assertEqual(prof["schema"], "SALES")
        self.assertEqual(prof["row_count"], 42)
        self.assertEqual([c["name"] for c in prof["columns"]], ["ORDER_ID", "AMT"])

    def test_schema_compare_columns(self):
        from routes import schema as sch
        conn = FakeConn(oracle_catalog_routes())
        with mock.patch.dict(sys.modules, {"oracledb": fake_oracledb(conn)}):
            cols = sch._fetch_source_columns({"source_type": "oracle", "server": "db", "database": "ORCL",
                                              "username": "u", "password": "pw"}, "HR")
        emp = {c["column"]: c["data_type"] for c in cols["EMP"]}
        self.assertEqual(emp["ID"], "DECIMAL(10,0)")
        self.assertEqual(emp["NAME"], "VARCHAR2(100)")
        self.assertEqual(emp["HIRED"], "ORACLE DATE")
        self.assertEqual(sch._expected_dbx_type("ORACLE DATE"), "TIMESTAMP")
        self.assertEqual(sch._expected_dbx_type("VARCHAR2(100)"), "STRING")
        self.assertEqual(sch._expected_dbx_type("BYTEINT"), "TINYINT")

    def test_sql_server_pool_refuses_clearly(self):
        import sql_pool
        with self.assertRaisesRegex(ValueError, "not supported for Oracle"):
            sql_pool.get_connection("oracle", "h", "d", "u", "p")


# ── routes ───────────────────────────────────────────────────────────────────

class TestRoutes(unittest.TestCase):
    def setUp(self):
        from flask import Flask
        from routes.discovery import discovery_bp
        from routes.migrate import migrate_bp
        from routes.source import source_bp
        from routes.workflow import workflow_bp
        app = Flask(__name__)
        app.secret_key = "t"
        for bp in (source_bp, workflow_bp, discovery_bp, migrate_bp):
            app.register_blueprint(bp)
        self.client = app.test_client()
        p = mock.patch("routes.auth.get_current_user",
                       return_value={"email": "a@b.c", "role": "Admin", "display_name": "A"})
        p.start()
        self.addCleanup(p.stop)
        for target in ("routes.source.stored_source_password_for", "routes.workflow.stored_source_password_for",
                       "security.stored_source_password_for"):
            q = mock.patch(target, return_value="pw")
            q.start()
            self.addCleanup(q.stop)

    def test_test_connection_routes_to_rdbms_client(self):
        with mock.patch("rdbms_client.test_connection", return_value={"success": True}) as t, \
                mock.patch("sql_pool.get_connection") as gc:
            r = self.client.post("/api/v1/source/test-connection",
                                 json={"source_type": "teradata", "server": "td", "username": "u"})
        self.assertEqual(r.status_code, 200)
        self.assertEqual(t.call_args[0][0], "teradata")
        self.assertEqual(t.call_args[0][3], "pw")                   # stored password, never from the client
        gc.assert_not_called()

    def test_oracle_needs_service_name(self):
        r = self.client.post("/api/v1/source/test-connection",
                             json={"source_type": "oracle", "server": "db", "username": "u"})
        self.assertEqual(r.status_code, 400)
        self.assertIn("Service name", r.get_json()["error"])

    def test_load_objects_and_tables(self):
        with mock.patch("rdbms_client.load_objects", return_value={"success": True, "grouped": {}, "total": 0}) as lo:
            r = self.client.post("/api/v1/source/load-objects",
                                 json={"source_type": "oracle", "server": "db", "database": "ORCL", "username": "u",
                                       "schema_filter": "HR"})
        self.assertEqual(r.status_code, 200)
        self.assertEqual(lo.call_args.kwargs["schema_filter"], "HR")
        conn = FakeConn(teradata_catalog_routes())
        with mock.patch.dict(sys.modules, {"teradatasql": fake_teradatasql(conn)}):
            r = self.client.post("/api/v1/workflow/list-tables",
                                 json={"source_type": "teradata", "server": "td", "database": "SALES", "username": "u"})
        body = r.get_json()
        self.assertTrue(body["success"], body)
        self.assertEqual(body["tables"][0]["full_name"], "SALES.ORDERS")

    def test_discovery_schemas(self):
        conn = FakeConn(oracle_catalog_routes())
        with mock.patch.dict(sys.modules, {"oracledb": fake_oracledb(conn)}):
            r = self.client.post("/api/v1/discovery/schemas",
                                 json={"source_config": {"source_type": "oracle", "server": "db", "database": "ORCL",
                                                         "username": "u", "password": "pw"}})
        self.assertEqual(r.get_json()["schemas"], ["HR", "SALES"])

    def test_direct_migration_says_use_pipeline_studio(self):
        r = self.client.post("/api/v1/migrate/list-tables",
                             json={"source_type": "teradata", "server": "td", "database": "d", "username": "u"})
        self.assertEqual(r.status_code, 400)
        self.assertIn("Pipeline Studio", r.get_json()["error"])


# ── Run & compare ────────────────────────────────────────────────────────────

ORA_PROC = """CREATE OR REPLACE PROCEDURE hr.get_emps(p_dept IN NUMBER, p_min IN NUMBER DEFAULT 0,
  p_rc OUT SYS_REFCURSOR) IS
BEGIN
  OPEN p_rc FOR SELECT id, sal FROM hr.emp WHERE dept = p_dept AND sal >= p_min;
END get_emps;"""
ORA_PIPE = """CREATE OR REPLACE FUNCTION hr.f_rows(p_n NUMBER) RETURN t_rows PIPELINED IS
BEGIN
  FOR r IN (SELECT id FROM hr.emp WHERE ROWNUM <= p_n) LOOP PIPE ROW(r); END LOOP;
END;"""
TD_PROC = """CREATE PROCEDURE sales.sp_total (IN p_region VARCHAR(10), OUT p_total DECIMAL(18,2))
BEGIN
  SELECT SUM(amt) INTO p_total FROM sales.orders WHERE region = p_region;
END;"""
TD_MACRO = """CREATE MACRO sales.top_cust (p_region VARCHAR(10), p_n INTEGER DEFAULT 10) AS (
SEL cust_id FROM sales.orders WHERE region = :p_region;
);"""


class TestExecStatements(unittest.TestCase):
    def _static(self, sql, otype, st):
        return nv.parse_source_sql(sql, otype, st)

    def test_oracle_statements(self):
        st = self._static(ORA_PROC, "stored_procedure", "oracle")
        stmt, args = nv.source_exec_statement("hr.get_emps", "stored_procedure", st, {"p_dept": 10}, dialect="oracle")
        self.assertEqual(stmt, "BEGIN hr.get_emps(p_dept => ?, p_rc => ?); END;")   # p_min keeps its DEFAULT
        self.assertEqual(args, [10, nv.OUT_CURSOR])
        self.assertIsNone(nv.source_exec_statement("hr.get_emps", "stored_procedure", st, {}, dialect="oracle")[0])
        fn = self._static(ORA_PIPE, "udf", "oracle")
        self.assertTrue(fn["returns_table"])
        self.assertEqual(nv.source_exec_statement("hr.f_rows", "udf", fn, {"p_n": 5}, dialect="oracle"),
                         ("SELECT * FROM TABLE(hr.f_rows(p_n => ?))", [5]))
        self.assertEqual(nv.source_exec_statement("F_TAX", "udf", {"params": [{"name": "a", "type": "NUMBER",
                                                                               "default": None, "output": False}]},
                                                  {"a": 3}, dialect="oracle", schema="HR"),
                         ("SELECT HR.F_TAX(a => ?) AS result FROM DUAL", [3]))
        self.assertEqual(nv.source_exec_statement("HR.PAY_PKG.HELPER", "udf", {"params": []}, {}, dialect="oracle"),
                         ("SELECT HR.PAY_PKG.HELPER AS result FROM DUAL", []))
        self.assertEqual(nv.source_exec_statement("hr.v_emp", "view", {"params": []}, {}, dialect="oracle")[0],
                         "SELECT * FROM hr.v_emp")
        self.assertIsNone(nv.source_exec_statement("hr.v;drop", "view", {"params": []}, {}, dialect="oracle")[0])

    def test_teradata_statements(self):
        st = self._static(TD_PROC, "stored_procedure", "teradata")
        self.assertEqual(nv.source_exec_statement("sales.sp_total", "stored_procedure", st, {"p_region": "EU"},
                                                  dialect="teradata"),
                         ('CALL "sales"."sp_total"(?, p_total)', ["EU"]))
        mac = self._static(TD_MACRO, "stored_procedure", "teradata")
        self.assertEqual(mac["source_kind"], "MACRO")
        self.assertEqual(nv.source_exec_statement("sales.top_cust", "stored_procedure", mac, {"p_region": "EU"},
                                                  dialect="teradata"),
                         ('EXEC "sales"."top_cust"(p_region = ?)', ["EU"]))
        self.assertEqual(nv.source_exec_statement("v_ord", "view", {"params": []}, {}, dialect="teradata",
                                                  schema="SALES")[0], 'SELECT * FROM "SALES"."v_ord"')

    def test_equality_probes(self):
        static = {"source_tables": ["hr.emp"]}
        probes = nv.eq_param_probes(static, "SELECT * FROM hr.emp WHERE dept = p_dept AND YEAR(h) = :p_y",
                                    ["p_dept", "p_y"], dialect="oracle")
        sql, label = probes["p_dept"][0]
        self.assertEqual(sql, "SELECT dept AS v FROM hr.emp WHERE dept IS NOT NULL GROUP BY dept "
                              "ORDER BY COUNT(*) DESC FETCH FIRST 1 ROWS ONLY")
        self.assertEqual(label, "hr.emp.dept")
        self.assertIn("EXTRACT(YEAR FROM h)", probes["p_y"][0][0])
        td = nv.eq_param_probes(static, "SEL * FROM hr.emp WHERE dept = p_dept", ["p_dept"], dialect="teradata")
        self.assertTrue(td["p_dept"][0][0].startswith("SELECT TOP 1 dept AS v"))
        # T-SQL probes are unchanged
        t = nv.eq_param_probes({"source_tables": ["dbo.Orders"]}, "SELECT * FROM dbo.Orders WHERE CustId = @CustId",
                               ["CustId"])
        self.assertTrue(t["CustId"][0][0].startswith("SELECT TOP 1 [CustId] AS v FROM [dbo].[Orders]"))


class TestRunAndCompare(unittest.TestCase):
    def _run(self, stype, conn, name, otype, static, params, modules):
        from routes import validate as v
        src = {"source_type": stype, "server": "h", "database": "SALES" if stype == "teradata" else "ORCL",
               "username": "hr"}
        with mock.patch.dict(sys.modules, modules), \
                mock.patch("routes.validate.get_config", return_value={"source": src}), \
                mock.patch("config_cache.get_source_password", return_value="pw"):
            return v._profile_source(name, otype, static, params)

    def test_oracle_view_uses_fetch_first_and_exact_aggregate_when_capped(self):
        from routes import validate as v
        conn = FakeConn([
            (r"FETCH FIRST", (("ID", "AMT"), [(i, 2.5) for i in range(5)])),
            (r"SELECT COUNT\(\*\)", (("C", "S0", "S1"), [(1000, 10.0, 2500.0)])),
        ])
        static = {"dialect": "oracle", "params": [], "returns_table": True}
        with mock.patch.object(v, "_SOURCE_ROW_CAP", 3):
            prof, msg = self._run("oracle", conn, "HR.V_EMP", "view", static, {},
                                  {"oracledb": fake_oracledb(conn)})
        self.assertEqual(msg, "")
        self.assertEqual(prof["row_count"], 1000)
        self.assertTrue(prof["exact"])
        self.assertEqual(prof["sums"], {"ID": 10.0, "AMT": 2500.0})
        first = conn.executed[0][0]
        self.assertIn("FETCH FIRST 4 ROWS ONLY", first)
        agg = conn.executed[1][0]
        self.assertIn('SUM(CAST(x."ID" AS FLOAT))', agg)
        self.assertIn(") x", agg)                                   # Oracle: no AS before the alias
        self.assertTrue(conn.rolled_back and conn.closed)

    def test_oracle_proc_reads_ref_cursor(self):
        cur_rows = FakeConn([(r".*", (("ID", "SAL"), [(1, 10), (2, 20)]))]).cursor()
        cur_rows.execute("SELECT")
        conn = FakeConn([(r"^BEGIN", ((), []))])
        conn.out_values["CURSOR"] = cur_rows
        static = nv.parse_source_sql(ORA_PROC, "stored_procedure", "oracle")
        prof, msg = self._run("oracle", conn, "hr.get_emps", "stored_procedure", static, {"p_dept": 10},
                              {"oracledb": fake_oracledb(conn)})
        self.assertEqual(msg, "")
        self.assertEqual(prof["row_count"], 2)
        sql, binds = conn.executed[0]
        self.assertEqual(sql, "BEGIN hr.get_emps(p_dept => :1, p_rc => :2); END;")
        self.assertEqual(binds[0], 10)
        self.assertIsInstance(binds[1], FakeVar)

    def test_teradata_call_compares_last_result_set(self):
        conn = FakeConn([
            (r"teradata_autocommit_off", ((), [])),
            (r"^CALL", [(("p_total",), [(99,)]), (("CUST", "AMT"), [("a", 1), ("b", 2), ("c", 3)])]),
        ])
        static = nv.parse_source_sql(TD_PROC, "stored_procedure", "teradata")
        prof, msg = self._run("teradata", conn, "sales.sp_total", "stored_procedure", static, {"p_region": "EU"},
                              {"teradatasql": fake_teradatasql(conn)})
        self.assertEqual(msg, "")
        self.assertEqual(prof["row_count"], 3)
        self.assertIn("teradata_autocommit_off", conn.executed[0][0])
        self.assertEqual(conn.executed[1], ('CALL "sales"."sp_total"(?, p_total)', ["EU"]))
        self.assertTrue(conn.rolled_back)

    def test_dialect_mismatch_is_reported(self):
        prof, msg = self._run("oracle", FakeConn(), "x", "view", {"dialect": "tsql", "params": []}, {}, {})
        self.assertIsNone(prof)
        self.assertIn("configured source is", msg)


# ── conversion ───────────────────────────────────────────────────────────────

class TestConversion(unittest.TestCase):
    def test_detection_and_prompts(self):
        self.assertEqual(sd.detect(".LOGON td/u,p;\nSEL a FROM t;\n.IF ERRORCODE <> 0 THEN .QUIT 8;"), "teradata")
        self.assertEqual(sd.detect("SELECT hr.seq.NEXTVAL INTO v FROM DUAL"), "oracle")
        self.assertIn("CONNECT BY", sd.ai_rules("oracle"))
        self.assertIn("Sequences", sd.ai_rules("oracle"))
        self.assertIn("BTEQ", sd.ai_rules("teradata"))
        self.assertIn("QUALIFY", sd.ai_rules("teradata"))

    def test_prepare_teradata(self):
        sql, notes = sd.prepare_teradata(".LOGON td/u,p;\nSEL a FROM t;\nDEL FROM s;\n.QUIT 0;\n")
        self.assertNotIn(".LOGON", sql)
        self.assertIn("SELECT a FROM t", sql)
        self.assertIn("DELETE FROM s", sql)
        self.assertTrue(any("BTEQ" in n for n in notes))
        sql, notes = sd.prepare_teradata(TD_MACRO)
        self.assertIn("CREATE PROCEDURE sales.top_cust", sql)
        self.assertIn("region = p_region", sql)
        self.assertTrue(any("macro" in n for n in notes))

    def test_rownum_becomes_limit(self):
        import sqlglot
        t = sd.apply_semantics(sqlglot.parse_one("SELECT a FROM t WHERE x = 1 AND ROWNUM <= 5", read="oracle"),
                               "oracle")
        self.assertEqual(t.sql("databricks"), "SELECT a FROM t WHERE x = 1 LIMIT 5")
        t = sd.apply_semantics(sqlglot.parse_one("SELECT a FROM t WHERE ROWNUM < 5 ORDER BY a", read="oracle"),
                               "oracle")
        self.assertIn("ROWNUM", t.sql("databricks"))                 # ORDER BY: left for a decision

    def test_rule_based_conversion(self):
        import snowflake_converter as sfc
        code, notes = sfc.convert_sql_object("hr.get_emps", "stored_procedure", ORA_PROC, "oracle")
        compile(code, "ora", "exec")
        self.assertIn("result_df = spark.sql(", code)                 # OPEN p_rc FOR -> result rows
        self.assertNotIn("TODO(manual): cursor", code)
        td_script = ".LOGON td/u,p;\n" + TD_MACRO + "\n.IF ERRORCODE <> 0 THEN .QUIT 8;\n"
        code, notes = sfc.convert_sql_object("sales.top_cust", "stored_procedure", td_script, "teradata")
        compile(code, "td", "exec")
        self.assertIn('dbutils.widgets.text("p_region"', code)
        self.assertIn(":p_region", code)                              # bound Spark parameter
        self.assertTrue(any("BTEQ" in n for n in notes))

    def test_leftovers_flagged(self):
        nb = 'df = spark.sql("SELECT hr.seq.NEXTVAL FROM emp")\n'
        r = nv.static_validate("x", "stored_procedure", "CREATE PROCEDURE x IS BEGIN NULL; END;", nb,
                               source_type="oracle")
        text = str(r["checks"])
        self.assertIn("NEXTVAL", text)


# ── notebooks and jobs ───────────────────────────────────────────────────────

class TestExtractNotebooksAndJobs(unittest.TestCase):
    def _common_fn(self):
        import metadata_notebooks as mn
        nbs = mn.generate_metadata_notebooks("cat", "sch", "/Volumes/c/s/landing")
        common = next(n["content"] if "content" in n else n.get("code", "") for n in nbs["notebooks"]
                      if "_jdbc_source_connection" in (n.get("content") or n.get("code") or ""))
        start = common.index("def _oracle_session_init")
        end = common.index("def _read_source_with")
        ns = {}
        exec(common[start:end], ns)
        return ns, common, nbs

    def test_notebook_jdbc_connection(self):
        ns, common, nbs = self._common_fn()
        fmt, opts, qtbl, qcol = ns["_jdbc_source_connection"](
            "oracle", {"server": "db:1522", "database": "PDB1", "username": "u"}, "secret")
        self.assertEqual(fmt, "jdbc")
        self.assertEqual(opts["url"], "jdbc:oracle:thin:@//db:1522/PDB1")
        for srv, db, want in (("db.freesql.example:2484", "SVC", "jdbc:oracle:thin:@tcps://db.freesql.example:2484/SVC"),
                              ("tcps://db:1522/PDB", "", "jdbc:oracle:thin:@tcps://db:1522/PDB"),
                              ("db:1600/SVC", "", "jdbc:oracle:thin:@//db:1600/SVC")):
            _, o, _, _ = ns["_jdbc_source_connection"]("oracle", {"server": srv, "database": db, "username": "u"}, "x")
            self.assertEqual(o["url"], want)
            self.assertEqual(o["url"], rc.jdbc_url("oracle", srv, db))
        self.assertEqual(opts["driver"], "oracle.jdbc.OracleDriver")
        self.assertEqual(opts["sessionInitStatement"],
                         "BEGIN EXECUTE IMMEDIATE 'ALTER SESSION SET NLS_DATE_FORMAT = ''YYYY-MM-DD HH24:MI:SS'' '; "
                         "EXECUTE IMMEDIATE 'ALTER SESSION SET NLS_TIMESTAMP_FORMAT = ''YYYY-MM-DD HH24:MI:SS.FF'' '; END;")
        self.assertEqual(qtbl("HR", 'A"B'), '"HR"."A""B"')
        fmt, opts, qtbl, qcol = ns["_jdbc_source_connection"](
            "teradata", {"server": "td", "database": "SALES", "username": "u", "logmech": "LDAP"}, "secret")
        self.assertEqual(opts["url"], "jdbc:teradata://td/DBS_PORT=1025,CHARSET=UTF8,DATABASE=SALES,LOGMECH=LDAP")
        self.assertEqual(qcol("amt"), '"amt"')
        # every generated notebook still compiles, and reconciliation knows both catalogues
        for nb in nbs["notebooks"]:
            code = nb.get("content") or nb.get("code") or ""
            src = "\n".join(l for l in code.splitlines() if not l.startswith("# MAGIC"))
            compile(src, nb.get("name", "nb"), "exec")
        allcode = "\n".join((n.get("content") or n.get("code") or "") for n in nbs["notebooks"])
        self.assertIn("FROM ALL_TAB_COLUMNS", allcode)
        self.assertIn("FROM DBC.ColumnsV", allcode)
        self.assertIn('"SELECT 1 AS ok FROM DUAL" if _CONNECTOR == "oracle"', allcode)

    def test_table_job_uses_jdbc_cluster_for_extract_and_recon(self):
        from pipeline_jobs import build_table_job_settings, JDBC_CLUSTER_KEY
        kw = dict(name="j", group_id="g", full_table="HR.EMP", workspace_path="/W", mode="standard",
                  stage_jobs={"extract": 1, "landing_to_bronze": 2, "bronze_to_silver": 3},
                  meta_catalog="c", meta_schema="s", landing_path="/Volumes/c/s/l")
        s = build_table_job_settings(**kw, source_connector="oracle")
        tasks = {t["task_key"]: t for t in s["tasks"]}
        for k in ("extract", "reconciliation"):
            self.assertEqual(tasks[k]["job_cluster_key"], JDBC_CLUSTER_KEY)
            self.assertNotIn("environment_key", tasks[k])
            self.assertIn("ojdbc8", tasks[k]["libraries"][0]["maven"]["coordinates"])
        for k in ("bronze", "silver", "cleanup"):
            self.assertEqual(tasks[k]["environment_key"], "Default")
        self.assertEqual(s["job_clusters"][0]["job_cluster_key"], JDBC_CLUSTER_KEY)
        self.assertIn("classic job cluster", s["description"])
        self.assertEqual(tasks["extract"]["notebook_task"]["base_parameters"]["password_b64"],
                         "{{job.parameters.password_b64}}")
        # other sources are unchanged
        plain = build_table_job_settings(**kw)
        self.assertNotIn("job_clusters", plain)
        self.assertTrue(all(t.get("environment_key") == "Default" for t in plain["tasks"]))

    def test_workflow_manager_picks_cluster_for_connector(self):
        import workflow_manager as wfm
        with mock.patch("config_cache.get_config",
                        return_value={"databricks_host": "https://adb-1.azuredatabricks.net",
                                      "jdbc_cluster_spark_version": "16.4.x-scala2.12"}):
            spec = wfm._jdbc_cluster_for("teradata")
        self.assertEqual((spec["node_type_id"], spec["spark_version"]), ("Standard_D4ds_v5", "16.4.x-scala2.12"))
        self.assertIsNone(wfm._jdbc_cluster_for("sqlserver"))

    def test_jdbc_runtime_reads_catalog_managed_tables(self):
        # RCA 2027-01-02: 15.4 LTS could not read the catalogManaged metadata tables
        self.assertGreaterEqual(rc.runtime_tuple(rc.job_cluster_spec()["spark_version"]), (16, 4))
        versions = [{"key": "15.4.x-scala2.12", "name": "15.4 LTS (includes Apache Spark 3.5.0, Scala 2.12)"},
                    {"key": "17.3.x-scala2.13", "name": "17.3 LTS (includes Apache Spark 4.0.0, Scala 2.13)"},
                    {"key": "17.3.x-cpu-ml-scala2.13", "name": "17.3 LTS ML"},
                    {"key": "18.1.x-scala2.13", "name": "18.1 (includes Apache Spark 4.1.0, Scala 2.13)"},
                    {"key": "17.3.x-photon-scala2.13", "name": "17.3 LTS Photon"}]
        self.assertEqual(rc.pick_lts_spark_version(versions), "17.3.x-scala2.13")
        self.assertEqual(rc.pick_lts_spark_version(versions[:1]), "")

        import workflow_manager as wfm

        class Dbx:
            host = "https://adb-9.azuredatabricks.net"
            calls = 0

            def _call(self, method, path, **kw):
                Dbx.calls += 1
                return {"versions": versions + [{"key": "18.3.x-scala2.13", "name": "18.3 LTS (Spark 4.1)"}]}
        wfm._LTS_CACHE.clear()
        with mock.patch("config_cache.get_config", return_value={"databricks_host": Dbx.host}):
            spec = wfm._jdbc_cluster_for("oracle", Dbx())
            wfm._jdbc_cluster_for("oracle", Dbx())
        self.assertEqual(spec["spark_version"], "18.3.x-scala2.13")
        self.assertEqual(Dbx.calls, 1)          # cached per workspace
        wfm._LTS_CACHE.clear()

    def test_shared_cluster_and_retries_for_jdbc_tasks(self):
        # RCA 2027-01-02: 50 job clusters x 4 cores hit a 10-core regional quota
        import workflow_manager as wfm
        from pipeline_jobs import build_table_job_settings
        with mock.patch("config_cache.get_config", return_value={"jdbc_existing_cluster_id": " 0102-x-abc "}):
            cl = wfm._jdbc_cluster_for("oracle")
        self.assertEqual(cl, {"existing_cluster_id": "0102-x-abc"})
        kw = dict(name="j", group_id="g", full_table="HR.EMP", workspace_path="/W", mode="standard",
                  stage_jobs={"extract": 1, "landing_to_bronze": 2, "bronze_to_silver": 3},
                  meta_catalog="c", meta_schema="s", landing_path="/Volumes/c/s/l")
        s = build_table_job_settings(**kw, source_connector="oracle", jdbc_cluster=cl)
        self.assertNotIn("job_clusters", s)
        tasks = {t["task_key"]: t for t in s["tasks"]}
        for k in ("extract", "reconciliation"):
            self.assertEqual(tasks[k]["existing_cluster_id"], "0102-x-abc")
            self.assertNotIn("job_cluster_key", tasks[k])
            self.assertIn("ojdbc8", tasks[k]["libraries"][0]["maven"]["coordinates"])
            self.assertEqual(tasks[k]["max_retries"], 2)
        self.assertIn("shared cluster 0102-x-abc", s["description"])
        self.assertNotIn("max_retries", tasks["bronze"])

    def test_medallion_landing_notebook(self):
        import medallion_notebooks as m
        for st, marker in (("oracle", "jdbc:oracle:thin:@"), ("teradata", "jdbc:teradata://")):
            code = m.generate_landing_zone(st, "h", "DB", "u",
                                           [{"schema": "S", "table": "T", "incremental_col": "U", "partition_col": "ID"}],
                                           landing_path="/Volumes/c/s/landing")
            src = "\n".join(l for l in code.splitlines() if not l.startswith("# MAGIC"))
            compile(src, st, "exec")
            self.assertIn(marker, code)
            self.assertIn(rc.JDBC_MAVEN[st], code)
        self.assertIn('_AS = "" if SOURCE_TYPE == "oracle" else "AS "', code)


if __name__ == "__main__":
    unittest.main()


class TestTableJobRerun(unittest.TestCase):
    """Rerun of a per-table job must be ONE Databricks run (2027-01-02: it
    started one partial run per stage, in parallel, without recon/DQ/cleanup)."""

    KEYS = ["extract", "bronze_silver", "reconciliation", "dq_metrics", "cleanup"]

    def test_tasks_for_stages(self):
        import workflow_manager as wfm
        all_st = ["extract", "dlt_bronze_silver"]
        self.assertIsNone(wfm._tasks_for_stages(all_st, all_st, self.KEYS))
        self.assertEqual(wfm._tasks_for_stages(["dlt_bronze_silver"], all_st, self.KEYS),
                         ["bronze_silver", "reconciliation", "dq_metrics", "cleanup"])
        self.assertEqual(wfm._tasks_for_stages(["extract"], all_st, self.KEYS), ["extract"])
        std = ["extract", "landing_to_bronze", "bronze_to_silver"]
        keys = ["extract", "bronze", "silver", "reconciliation", "cleanup"]
        self.assertEqual(wfm._tasks_for_stages(["landing_to_bronze", "bronze_to_silver"], std, keys),
                         ["bronze", "silver", "reconciliation", "cleanup"])

    def _group(self, wfm, failed_stage):
        gid = "g-rerun-test"
        jobs = {}
        for i, st in enumerate(["extract", "dlt_bronze_silver"], 1):
            jid = f"{gid}-{st}"
            jobs[jid] = {"job_id": jid, "job_name": jid, "stage": st, "order": i, "group_id": gid,
                         "status": "failed" if st == failed_stage else "success", "enabled": True}
        return gid, {"group_id": gid, "job_ids": list(jobs)}, jobs

    def _rerun(self, failed_stage):
        import workflow_manager as wfm
        gid, grp, jobs = self._group(wfm, failed_stage)
        calls = []

        def fake_submit(group_id, **kw):
            calls.append((group_id, kw.get("only_stages")))
            return {"success": True, "run_id": 77, "local_run_ids": {"extract": "r1", "dlt_bronze_silver": "r2"}}
        with mock.patch.dict(wfm.JOB_REGISTRY, jobs), \
                mock.patch.object(wfm, "_get_group", return_value=grp), \
                mock.patch.object(wfm, "run_pipeline_on_databricks", side_effect=fake_submit), \
                mock.patch.object(wfm, "run_job", side_effect=AssertionError("per-stage run_job")):
            res = wfm.rerun_from_failure(gid)
        return gid, res, calls

    def test_rerun_from_extract_is_one_full_run(self):
        gid, res, calls = self._rerun("extract")
        self.assertTrue(res["success"])
        self.assertEqual(calls, [(gid, None)])          # whole job, once
        self.assertEqual(res["dbr_run_id"], 77)

    def test_rerun_from_load_stage_is_one_partial_run(self):
        gid, res, calls = self._rerun("dlt_bronze_silver")
        self.assertEqual(calls, [(gid, ["dlt_bronze_silver"])])

    def test_run_pipeline_group_is_one_run(self):
        import workflow_manager as wfm
        gid, grp, jobs = self._group(wfm, "")
        with mock.patch.dict(wfm.JOB_REGISTRY, jobs), \
                mock.patch.object(wfm, "_get_group", return_value=grp), \
                mock.patch.object(wfm, "run_pipeline_on_databricks",
                                  return_value={"success": True, "run_id": 5, "local_run_ids": {"extract": "a"}}) as rp, \
                mock.patch.object(wfm, "run_job", side_effect=AssertionError("per-stage run_job")):
            res = wfm.run_pipeline_group(gid, force_full=True)
        rp.assert_called_once_with(gid, load_type="full")
        self.assertTrue(res["success"])
