"""Medium-severity hardening: SQL quoting, source-name validation, DLT code
generation, CSRF, audit append-only, rollback reporting, PII governance and
the Access Connector role. Nothing here reaches a workspace or database."""

import os
import re
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import security  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
APP_DIR = ROOT / "migration_utility"


class TestDatabricksQuoting(unittest.TestCase):
    def test_literal_escapes_backslash_and_quote(self):
        self.assertEqual(security.dbsql_literal("it's"), "'it\\'s'")
        self.assertEqual(security.dbsql_literal("a\\'b"), "'a\\\\\\'b'")
        self.assertEqual(security.dbsql_literal("C:\\x\\"), "'C:\\\\x\\\\'")
        self.assertEqual(security.dbsql_literal(None), "NULL")

    def test_literal_cannot_be_broken_out_of(self):
        """After stripping escaped pairs, no bare quote remains inside."""
        for payload in ["x\\' OR '1'='1", "\\\\'; DROP TABLE t; --", "'''", "\\"]:
            lit = security.dbsql_literal(payload)
            inner = re.sub(r"\\.", "", lit[1:-1])
            self.assertNotIn("'", inner, payload)
            self.assertFalse(lit[1:-1].endswith("\\") and not lit[1:-1].endswith("\\\\"), payload)

    def test_like_contains_escapes_wildcards(self):
        self.assertEqual(security.dbsql_like_contains("a_b%"), "'%a\\\\_b\\\\%%'")

    def test_identifiers(self):
        self.assertEqual(security.bq("we`ird"), "`we``ird`")
        self.assertEqual(security.bracket_ident("a]b"), "[a]]b]")
        self.assertEqual(security.dquote_ident('a"b'), '"a""b"')

    def test_workflow_manager_esc_uses_safe_literal(self):
        import workflow_manager as wfm
        self.assertEqual(wfm._esc("x\\' OR 1=1 --"), security.dbsql_literal("x\\' OR 1=1 --"))

    def test_archive_filter_quotes_tags(self):
        src = (APP_DIR / "workflow_manager.py").read_text(encoding="utf-8")
        self.assertNotIn("LIKE '%{source_tag}%'", src)
        self.assertNotIn("LIKE '%{mapping_tag}%'", src)
        self.assertIn("dbsql_like_contains(source_tag)", src)
        self.assertNotIn("group_id = '{group_id}'", src)
        self.assertNotIn("group_id = '{_grp}'", src)

    def test_no_raw_backtick_interpolation_in_sql_modules(self):
        for f in ("unity_catalog_executor.py", "data_migrator.py", "routes/schema.py",
                  "routes/settings.py", "routes/workflow.py"):
            src = (APP_DIR / f).read_text(encoding="utf-8")
            sql_lines = [l for l in src.splitlines() if re.search(r"`\{[A-Za-z_][\w\.]*\}`", l)
                         and '"detail"' not in l and "pr_description" not in l]
            self.assertEqual(sql_lines, [], f)

    def test_uc_executor_table_check_uses_literal(self):
        src = (APP_DIR / "unity_catalog_executor.py").read_text(encoding="utf-8")
        self.assertNotIn("table_name = '{table_name}'", src)
        self.assertIn("table_name = {dbsql_literal(table_name)}", src)

    def test_migrator_batch_values_escaped(self):
        src = (APP_DIR / "data_migrator.py").read_text(encoding="utf-8")
        self.assertIn('return "NULL" if s == "" else dbsql_literal(s)', src)


class TestGeneratedNotebookEscaping(unittest.TestCase):
    def _helpers(self):
        import metadata_notebooks as m
        src = m._gen_common_functions("now")
        code = src[src.index("def _sql_esc"):src.index("def _resolve_bronze_table")]
        ns = {}
        exec(code, ns)  # noqa: S102 - our own generated helper code
        return ns

    def test_helpers_escape_backslash(self):
        ns = self._helpers()
        self.assertEqual(ns["_esc"]("a\\'b"), security.dbsql_literal("a\\'b"))
        self.assertEqual(ns["_sql_esc"]("it's"), "it\\'s")

    def test_truncation_cannot_split_escape(self):
        ns = self._helpers()
        out = ns["_sql_esc"]("x" * 499 + "'")
        self.assertTrue(out.endswith("\\'"))
        out = ns["_sql_esc"]("x" * 499 + "\\")
        self.assertTrue(out.endswith("\\\\"))

    def test_failed_rollback_is_reported(self):
        src = (APP_DIR / "metadata_notebooks.py").read_text(encoding="utf-8")
        self.assertEqual(src.count("ROLLBACK FAILED"), 2)
        for tbl in ("bronze_table", "silver_table"):
            block = src[src.index(f"RESTORE TABLE {{{{{tbl}}}}}"):][:600]
            self.assertNotIn("except Exception:\n            pass", block.replace("\r\n", "\n"))


class TestSourceSystemSql(unittest.TestCase):
    def test_safe_source_name(self):
        self.assertEqual(security.safe_source_name("dbo"), "dbo")
        self.assertEqual(security.safe_source_name(""), "")
        for bad in ("dbo'; DROP TABLE x;--", "a b", "db.x", "x]", 'a"b', "a\\b"):
            with self.assertRaises(ValueError, msg=bad):
                security.safe_source_name(bad)

    def test_profiler_quotes_identifiers(self):
        src = (APP_DIR / "data_profiler.py").read_text(encoding="utf-8")
        self.assertNotIn("[{schema}].[{table}]", src)
        self.assertNotIn("[{cname}]", src)
        self.assertNotIn("'{schema_filter}'", src)

    def test_no_raw_schema_filter_or_database_in_source_sql(self):
        for f in ("data_profiler.py", "discovery_agent.py", "routes/workflow.py",
                  "routes/discovery.py", "snowflake_connector.py"):
            src = (APP_DIR / f).read_text(encoding="utf-8")
            self.assertNotIn("'{schema_filter}'", src, f)
            self.assertNotIn("'{_schema_safe}'", src, f)
            self.assertNotIn("{database}.INFORMATION_SCHEMA", src, f)
            self.assertNotIn("'{database}'", src, f)


class TestDltCodegen(unittest.TestCase):
    def test_malicious_table_name_rejected(self):
        import medallion_notebooks as mn
        evil = 'x", comment=__import__("os").system("id"), y="'
        for fn in (mn.generate_bronze, mn.generate_silver):
            with self.assertRaises(ValueError):
                fn([{"table": evil, "schema": "dbo"}])

    def test_normal_names_still_work(self):
        import medallion_notebooks as mn
        out = mn.generate_bronze([{"table": "Order Details", "schema": "dbo"}])
        self.assertIn("Order Details", out)


class TestCsrf(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import app as flask_app
        cls.app = flask_app.app
        cls.app.config["TESTING"] = True

    def _post(self, headers):
        user = {"email": "dev@test.com", "role": "Developer", "display_name": "D"}
        with patch("routes.auth.get_current_user", return_value=user):
            return self.app.test_client().post("/api/v1/workflow/create-pipeline", json={}, headers=headers)

    def test_missing_header_blocked(self):
        resp = self._post({"X-Requested-With": ""})
        self.assertEqual(resp.status_code, 403)
        self.assertIn("Request blocked", resp.get_json()["error"])

    def test_cross_origin_blocked(self):
        resp = self._post({"X-Requested-With": "MigrationStudio", "Origin": "https://evil.example"})
        self.assertEqual(resp.status_code, 403)

    def test_same_origin_passes_guard(self):
        resp = self._post({"X-Requested-With": "MigrationStudio", "Origin": "http://localhost"})
        self.assertNotEqual(resp.status_code, 403)

    def test_get_not_affected(self):
        self.assertEqual(security.csrf_error("GET", "/api/v1/x", {}, "h"), "")
        self.assertEqual(security.csrf_error("POST", "/static/x", {}, "h"), "")

    def test_client_script_loaded_first(self):
        html = (APP_DIR / "templates" / "index.html").read_text(encoding="utf-8")
        self.assertLess(html.index("/static/csrf.js"), html.index("<script>"))
        js = (APP_DIR / "static" / "csrf.js").read_text(encoding="utf-8")
        self.assertIn("'X-Requested-With', VAL = 'MigrationStudio'", js)


class TestGovernance(unittest.TestCase):
    def test_audit_table_append_only(self):
        src = (APP_DIR / "dbsql_client.py").read_text(encoding="utf-8")
        self.assertIn("'delta.appendOnly' = 'true'", src)
        self.assertIn("ALTER TABLE {catalog}.{schema}.audit_log SET TBLPROPERTIES ('delta.appendOnly' = 'true')", src)

    def test_access_connector_least_privilege(self):
        for f in (APP_DIR / "AutoInfraCreation.py", ROOT / "deploy" / "infra_setup_app.py"):
            src = f.read_text(encoding="utf-8")
            self.assertNotIn('"Storage Blob Data Owner"', src, f.name)
            self.assertIn('"Storage Blob Data Contributor"', src, f.name)

    def test_pii_statements(self):
        from pii_governance import build_statements
        cols = [{"name": "email", "data_type": "nvarchar", "pii_tags": ["email"]},
                {"name": "dob", "data_type": "date", "pii_tags": ["dob"]},
                {"name": "id", "pii_tags": []}]
        stmts, notes = build_statements("main.sales.customers", cols, "pii-readers")
        joined = "\n".join(stmts)
        self.assertIn("ALTER TABLE `main`.`sales`.`customers` SET TAGS ('contains_pii' = 'true')", joined)
        self.assertIn("ALTER COLUMN `email` SET TAGS ('pii' = 'email')", joined)
        self.assertIn("is_account_group_member('pii-readers')", joined)
        self.assertIn("ALTER COLUMN `email` SET MASK", joined)
        self.assertNotIn("ALTER COLUMN `dob` SET MASK", joined)
        self.assertTrue(any("dob" in n for n in notes))
        self.assertNotIn("`id`", joined)

    def test_pii_tags_only_without_group(self):
        from pii_governance import build_statements
        stmts, _ = build_statements("a.b.c", [{"name": "e", "pii_tags": ["email"]}])
        self.assertFalse(any("MASK" in s or "FUNCTION" in s for s in stmts))

    def test_pii_rejects_bad_input(self):
        from pii_governance import build_statements
        with self.assertRaises(ValueError):
            build_statements("just_a_table", [{"name": "e", "pii_tags": ["email"]}])
        with self.assertRaises(ValueError):
            build_statements("a.b.c", [{"name": "e", "pii_tags": ["email"]}], "x'); DROP")
        stmts, _ = build_statements("a.b.c", [{"name": "we`ird", "pii_tags": ["email", "x'y"]}])
        self.assertIn("`we``ird`", "\n".join(stmts))
        self.assertNotIn("x'y", "\n".join(stmts))

    def test_pii_endpoint(self):
        import app as flask_app
        user = {"email": "dev@test.com", "role": "Developer", "display_name": "D"}
        with patch("routes.auth.get_current_user", return_value=user), \
             patch("dbsql_client.execute_write", return_value=0) as w:
            resp = flask_app.app.test_client().post("/api/v1/discovery/pii/apply", json={
                "target_table": "main.sales.customers",
                "columns": [{"name": "email", "data_type": "string", "pii_tags": ["email"]}]})
        data = resp.get_json()
        self.assertTrue(data["success"], data)
        self.assertEqual(w.call_count, 2)

    def test_profile_header_escaped(self):
        js = (APP_DIR / "static" / "discovery.js").read_text(encoding="utf-8")
        self.assertIn("'+_he(prof.table)+'", js)


if __name__ == "__main__":
    unittest.main()
