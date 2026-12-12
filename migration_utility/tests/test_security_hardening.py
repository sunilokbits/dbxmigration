"""Security hardening: roles, stored-secret host binding, read-only SQL,
audit integrity, Flask key, security headers and deploy config.

No test here reaches a Databricks workspace: identity, secrets and outbound
HTTP are patched.
"""

import os
import re
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import security  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
APP_DIR = ROOT / "migration_utility"

SAVED_HOST = "https://adb-111.11.azuredatabricks.net"


def _user(role):
    return {"email": f"{role.lower()}@test.com", "role": role, "display_name": role}


class TestRolePolicy(unittest.TestCase):
    def test_users_group_is_not_admin(self):
        import identity
        self.assertNotIn("users", identity._ADMIN_GROUPS)
        self.assertEqual(identity._resolve_role(["users"]), "Viewer")
        self.assertEqual(identity._resolve_role(["users", "admins"]), "Admin")
        self.assertEqual(identity._resolve_role(["migration-studio-developers"]), "Developer")

    def test_required_role(self):
        r = security.required_role
        self.assertEqual(r("/api/v1/workflow/stats", "GET"), "Viewer")
        self.assertEqual(r("/api/v1/workflow/create-pipeline", "POST"), "Developer")
        self.assertEqual(r("/api/v1/unity-catalog/execute", "POST"), "Developer")
        self.assertEqual(r("/api/v1/genie/fm/execute-sql", "POST"), "Developer")
        self.assertEqual(r("/api/v1/finops/estimate", "POST"), "Viewer")
        self.assertEqual(r("/api/v1/deploy-config", "GET"), "Viewer")
        self.assertEqual(r("/api/v1/deploy-config", "POST"), "Developer")
        self.assertEqual(r("/api/v1/deploy-infra-stream", "GET"), "Admin")
        self.assertEqual(r("/api/v1/settings/secrets", "GET"), "Admin")
        self.assertEqual(r("/api/v1/admin/users", "GET"), "Admin")

    def test_role_rank(self):
        self.assertTrue(security.role_at_least("Admin", "Developer"))
        self.assertTrue(security.role_at_least("Developer", "Developer"))
        self.assertFalse(security.role_at_least("Viewer", "Developer"))
        self.assertFalse(security.role_at_least(None, "Viewer"))

    def test_bootstrap_skipped_when_operator_admins_configured(self):
        import identity
        with patch.object(identity, "_FORCED_ADMIN_EMAILS", {"owner@test.com"}), \
             patch("dbsql_client.get_catalog_schema", return_value=("c", "s")), \
             patch("dbsql_client.execute_query", return_value=[]) as q, \
             patch("dbsql_client.execute_write") as w:
            user = identity._apply_stored_role({"email": "random@test.com", "role": "Viewer"})
        self.assertEqual(user["role"], "Viewer")
        w.assert_not_called()
        self.assertEqual(q.call_count, 1)  # only the user's own role lookup


class TestRoleEnforcedOnRoutes(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import app as flask_app
        cls.app = flask_app.app
        cls.app.config["TESTING"] = True

    def _call(self, role, method, path, **kw):
        with patch("routes.auth.get_current_user", return_value=_user(role)):
            return getattr(self.app.test_client(), method)(path, **kw)

    def test_viewer_cannot_mutate(self):
        resp = self._call("Viewer", "post", "/api/v1/workflow/create-pipeline", json={})
        self.assertEqual(resp.status_code, 403)
        self.assertIn("Developer role required", resp.get_json()["error"])

    def test_viewer_cannot_run_sql(self):
        resp = self._call("Viewer", "post", "/api/v1/genie/fm/execute-sql", json={"sql": "SELECT 1"})
        self.assertEqual(resp.status_code, 403)

    def test_developer_cannot_change_protected_settings_or_deploy_infra(self):
        existing = {"databricks_host": SAVED_HOST, "source": {"server": "sql01", "source_type": "sqlserver"}}
        with patch("config_cache.get_config", return_value=existing), patch("config_cache.save_config") as save:
            resp = self._call("Developer", "post", "/api/v1/deploy-config",
                              json={"databricks_host": "https://attacker.example"})
            self.assertEqual(resp.status_code, 403)
            self.assertIn("databricks_host", resp.get_json()["error"])
            resp = self._call("Developer", "post", "/api/v1/deploy-config",
                              json={"source": {"server": "evil.example", "source_type": "sqlserver", "password": ""}})
            self.assertEqual(resp.status_code, 403)
            save.assert_not_called()
        self.assertEqual(self._call("Developer", "get", "/api/v1/deploy-infra-stream").status_code, 403)
        self.assertEqual(self._call("Developer", "post", "/api/v1/settings/clean-metadata", json={}).status_code, 403)

    def test_developer_can_save_layer_mapping_round_trip(self):
        from secrets_helper import MASKED_VALUE
        existing = {"databricks_host": SAVED_HOST, "databricks_token": "dapi-x",
                    "source": {"server": "sql01", "source_type": "sqlserver"}}
        payload = {"databricks_host": SAVED_HOST + "/", "databricks_token": MASKED_VALUE,
                   "source": {"server": "sql01", "source_type": "sqlserver", "password": MASKED_VALUE},
                   "selected_setting": "ExistingSetting",
                   "existing_setting": {"medallion_layer_mapping": {"bronze": {"catalog": "c", "schema": "s"}}}}
        with patch("config_cache.get_config", return_value=existing), \
             patch("config_cache.save_config") as save:
            resp = self._call("Developer", "post", "/api/v1/deploy-config", json=payload)
        self.assertNotEqual(resp.status_code, 403, resp.get_json())
        save.assert_called_once()

    def test_viewer_can_read(self):
        with patch("routes.settings.get_config", return_value={}):
            resp = self._call("Viewer", "get", "/api/v1/deploy-config")
        self.assertEqual(resp.status_code, 200)


class TestReadOnlySql(unittest.TestCase):
    def ok(self, sql):
        return security.is_read_only_sql(sql)[0]

    def test_allows_reads(self):
        for sql in ("SELECT 1", "select * from a.b.c where x = 'DROP TABLE t';",
                    "WITH x AS (SELECT 1) SELECT * FROM x", "SHOW TABLES IN main.default",
                    "DESCRIBE TABLE a.b.c", "EXPLAIN SELECT 1", "-- note\nSELECT replace(name, 'a', 'b') FROM t",
                    "SELECT `delete` FROM t", "SELECT update_ts, deleted_flag FROM t"):
            self.assertTrue(self.ok(sql), sql)

    def test_blocks_writes(self):
        for sql in ("DROP TABLE a.b.c", "/* hi */ DELETE FROM t", "-- x\nGRANT SELECT ON t TO `x`",
                    "WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x",
                    "SELECT 1; DROP TABLE t", "SELECT 1; SELECT 2", "MERGE INTO t USING s ON 1=1",
                    "CREATE TABLE t AS SELECT 1", "OPTIMIZE t", "", "   ", "SELECT 'unterminated",
                    "/* unterminated SELECT 1"):
            self.assertFalse(self.ok(sql), sql)

    def test_genie_route_blocks_write_sql(self):
        import app as flask_app
        with patch("routes.auth.get_current_user", return_value=_user("Developer")):
            resp = flask_app.app.test_client().post("/api/v1/genie/fm/execute-sql",
                                                    json={"sql": "DROP TABLE main.default.x"})
        self.assertEqual(resp.status_code, 400)
        self.assertEqual(resp.get_json()["state"], "BLOCKED")

    def test_custom_sql_write_blocked_for_developer(self):
        import app as flask_app
        with patch("routes.auth.get_current_user", return_value=_user("Developer")), \
             patch("routes.databricks._uc_creds", return_value=(SAVED_HOST, "tok", "main", "default")), \
             patch("routes.databricks.UnityCatalogExecutor") as ex:
            resp = flask_app.app.test_client().post("/api/v1/unity-catalog/execute", json={
                "table_name": "__custom__", "warehouse_id": "w1", "execute_sql": "DROP SCHEMA main.x CASCADE"})
        self.assertEqual(resp.status_code, 403)
        ex.assert_not_called()

    def test_custom_sql_write_allowed_for_admin(self):
        import app as flask_app
        inst = MagicMock()
        inst.execute_custom_sql.return_value = {"success": True}
        with patch("routes.auth.get_current_user", return_value=_user("Admin")), \
             patch("routes.databricks._uc_creds", return_value=(SAVED_HOST, "tok", "main", "default")), \
             patch("routes.databricks.UnityCatalogExecutor", return_value=inst):
            resp = flask_app.app.test_client().post("/api/v1/unity-catalog/execute", json={
                "table_name": "__custom__", "warehouse_id": "w1", "execute_sql": "CREATE SCHEMA main.x"})
        self.assertEqual(resp.status_code, 200)
        inst.execute_custom_sql.assert_called_once()


class TestStoredSecretsStayOnSavedHost(unittest.TestCase):
    def setUp(self):
        p = patch("config_cache.get_config", return_value={
            "databricks_host": SAVED_HOST,
            "source": {"server": "sql01.contoso.com", "source_type": "sqlserver"}})
        p.start()
        self.addCleanup(p.stop)
        e = patch.dict(os.environ, {"DATABRICKS_HOST": "adb-111.11.azuredatabricks.net"})
        e.start()
        self.addCleanup(e.stop)

    def test_host_matching(self):
        self.assertTrue(security.may_use_stored_secret(SAVED_HOST + "/"))
        self.assertTrue(security.may_use_stored_secret("adb-111.11.azuredatabricks.net"))
        self.assertTrue(security.may_use_stored_secret("HTTPS://ADB-111.11.AZUREDATABRICKS.NET:443"))
        self.assertFalse(security.may_use_stored_secret("https://attacker.example"))
        self.assertFalse(security.may_use_stored_secret("https://adb-111.11.azuredatabricks.net.evil.io"))
        self.assertFalse(security.may_use_stored_secret(""))

    def test_stored_token_helper(self):
        with patch("config_cache.get_databricks_token", return_value="dapi-real"):
            self.assertEqual(security.stored_databricks_token_for(SAVED_HOST), "dapi-real")
            self.assertEqual(security.stored_databricks_token_for(""), "dapi-real")
            self.assertEqual(security.stored_databricks_token_for("https://attacker.example"), "")

    def test_stored_source_password_helper(self):
        with patch("config_cache.get_source_password", return_value="pw"):
            self.assertEqual(security.stored_source_password_for("SQL01.contoso.com,1433"), "pw")
            self.assertEqual(security.stored_source_password_for("tcp:sql01.contoso.com"), "pw")
            self.assertEqual(security.stored_source_password_for(""), "pw")
            self.assertEqual(security.stored_source_password_for("evil.example"), "")

    def test_test_databricks_never_sends_stored_token_elsewhere(self):
        import app as flask_app
        with patch("routes.auth.get_current_user", return_value=_user("Admin")), \
             patch("config_cache.get_databricks_token", return_value="dapi-real"), \
             patch("requests.get") as get:
            resp = flask_app.app.test_client().post("/api/v1/test-databricks", json={
                "databricks_host": "https://attacker.example", "databricks_token": ""})
        self.assertFalse(resp.get_json()["success"])
        self.assertIn("saved Databricks workspace", resp.get_json()["error"])
        get.assert_not_called()

    def test_test_databricks_uses_stored_token_for_saved_host(self):
        import app as flask_app
        ok = MagicMock(status_code=200)
        ok.json.return_value = {"clusters": []}
        with patch("routes.auth.get_current_user", return_value=_user("Admin")), \
             patch("config_cache.get_databricks_token", return_value="dapi-real"), \
             patch("requests.get", return_value=ok) as get:
            resp = flask_app.app.test_client().post("/api/v1/test-databricks", json={
                "databricks_host": SAVED_HOST, "databricks_token": "••••••••"})
        self.assertTrue(resp.get_json()["success"])
        self.assertEqual(get.call_args.kwargs["headers"]["Authorization"], "Bearer dapi-real")

    def test_typed_token_to_internal_host_rejected(self):
        host, token, err = security.resolve_databricks_credentials("https://127.0.0.1", "dapi-typed")
        self.assertTrue(err)
        self.assertEqual(token, "")

    def test_uc_creds_drop_token_for_other_host(self):
        from routes import databricks as dbr
        with patch("routes.databricks.get_config", return_value={"databricks_host": SAVED_HOST}), \
             patch("config_cache.get_databricks_token", return_value="dapi-real"):
            self.assertEqual(dbr._uc_creds({"host": "https://attacker.example"})[1], "")
            self.assertEqual(dbr._uc_creds({})[1], "dapi-real")

    def test_mcp_initialize_rejects_foreign_endpoint(self):
        import app as flask_app
        with patch("routes.auth.get_current_user", return_value=_user("Developer")), \
             patch("routes.genie.requests.post") as post:
            resp = flask_app.app.test_client().post("/api/v1/genie/mcp/initialize",
                                                    json={"endpoint_url": "https://attacker.example/mcp"})
        self.assertEqual(resp.status_code, 400)
        post.assert_not_called()

    def test_no_route_falls_back_to_unbound_stored_token(self):
        """Every request-driven 'masked token -> stored token' fallback in the
        routes goes through the host-bound helper."""
        pat = re.compile(r"is_masked\((?:dbx_)?token\):\s*\n\s*(?:dbx_)?token = get_databricks_token\(\)")
        for f in (APP_DIR / "routes").glob("*.py"):
            self.assertIsNone(pat.search(f.read_text(encoding="utf-8")), f.name)


class TestAuditAndDeployConfig(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import app as flask_app
        cls.app = flask_app.app
        cls.app.config["TESTING"] = True

    def test_audit_event_user_and_severity_set_server_side(self):
        saved = []
        with patch("routes.auth.get_current_user", return_value=_user("Viewer")), \
             patch("routes.reports._append_audit_event", side_effect=saved.append):
            resp = self.app.test_client().post("/api/v1/audit/events", json={
                "event": "x", "user": "ceo@corp.com", "severity": "<img src=x onerror=alert(1)>",
                "category": "\" onmouseover=alert(1)", "timestamp": "1999-01-01"})
        self.assertEqual(resp.status_code, 200)
        ev = saved[0]
        self.assertEqual(ev["user"], "viewer@test.com")
        self.assertEqual(ev["severity"], "info")
        self.assertEqual(ev["category"], "access")
        self.assertNotEqual(ev["timestamp"], "1999-01-01")

    def test_deploy_config_masks_azure_client_secret(self):
        with patch("routes.auth.get_current_user", return_value=_user("Viewer")), \
             patch("routes.settings.get_config", return_value={"azure_client_secret": "s3cret"}):
            data = self.app.test_client().get("/api/v1/deploy-config").get_json()
        self.assertNotEqual(data["config"]["azure_client_secret"], "s3cret")

    def test_masked_azure_secret_keeps_saved_value(self):
        from secrets_helper import MASKED_VALUE
        with patch("routes.auth.get_current_user", return_value=_user("Admin")), \
             patch("config_cache.get_config", return_value={"azure_client_secret": "s3cret"}), \
             patch("config_cache.save_config") as save:
            self.app.test_client().post("/api/v1/deploy-config",
                                        json={"azure_client_secret": MASKED_VALUE})
        saved = save.call_args.args[0]
        self.assertEqual(saved["azure_client_secret"], "s3cret")

    def test_infra_deploy_is_admin_only_in_code(self):
        src = (APP_DIR / "routes" / "settings.py").read_text(encoding="utf-8")
        block = src[src.index('"/deploy-infra-stream"'):src.index("def deploy_infra_stream")]
        self.assertIn("@_admin_required", block)
        self.assertIn('log_action("infra_deploy_started"', src)


class TestSecretKeyAndHeaders(unittest.TestCase):
    def test_committed_keys_rejected(self):
        import app as flask_app
        for weak in ("dbx-migration-studio-secret-key-2026", "migration-studio-secret-change-me", "short"):
            with patch.dict(os.environ, {"FLASK_SECRET_KEY": weak}), \
                 patch("secrets_helper.get_secret", return_value="REPLACE_ME"):
                key = flask_app._resolve_flask_secret_key()
            self.assertNotEqual(key, weak)
            self.assertGreaterEqual(len(key), 32)

    def test_secret_scope_key_used(self):
        import app as flask_app
        with patch.dict(os.environ, {"FLASK_SECRET_KEY": ""}), \
             patch("secrets_helper.get_secret", return_value="x" * 64):
            self.assertEqual(flask_app._resolve_flask_secret_key(), "x" * 64)

    def test_no_committed_secret_key_or_users_scope_grant(self):
        self.assertNotIn("dbx-migration-studio-secret-key-2026", (ROOT / "app.yml").read_text(encoding="utf-8"))
        scope = (ROOT / "resources" / "secret_scope.yml").read_text(encoding="utf-8")
        self.assertNotIn("group_name: users", scope)
        ci = (ROOT / ".github" / "workflows" / "cicd.yml").read_text(encoding="utf-8")
        self.assertIn('"$key" = "flask-secret-key"', ci)

    def test_security_headers(self):
        import app as flask_app
        resp = flask_app.app.test_client().get("/static/main.css")
        csp = resp.headers.get("Content-Security-Policy", "")
        self.assertIn("object-src 'none'", csp)
        self.assertIn("connect-src 'self'", csp)
        self.assertIn("https://cdn.jsdelivr.net", csp)
        self.assertEqual(resp.headers.get("X-Content-Type-Options"), "nosniff")


class TestHarnessName(unittest.TestCase):
    def test_newline_in_name_cannot_inject_code(self):
        import notebook_validator as nv
        src = nv.build_harness("x\nimport os; os.system('id')", "df = spark.range(1)")
        for line in src.splitlines():
            self.assertFalse(line.startswith("import os; os.system"), line)


if __name__ == "__main__":
    unittest.main()


class TestComplianceLabel(unittest.TestCase):
    def test_compliance_score_labelled_as_estimate(self):
        html = (APP_DIR / "templates" / "index.html").read_text(encoding="utf-8")
        self.assertIn("Compliance Score (estimated)", html)
        self.assertIn("(self-assessment, estimated)", html)


class TestFrontEndEscaping(unittest.TestCase):
    """The shared HTML escape helpers must be quote-safe (they are used inside
    attribute values), and the JS-string helper must not let quotes through."""

    HELPERS = [
        ("main.js", "_escHtml"), ("main.js", "_esc"), ("reports.js", "escHtml"),
        ("validate.js", "_vesc"), ("supplementary.js", "_fmEscHtml"),
        ("supplementary.js", "_esc"), ("genie-mcp.js", "_esc"),
    ]

    def _fn_source(self, file, name):
        src = (APP_DIR / "static" / file).read_text(encoding="utf-8")
        m = re.search(r"function " + re.escape(name) + r"\(s\)\{.*?\n\}|function " + re.escape(name) + r"\(s\)\{[^\n]*\}", src, re.S)
        self.assertIsNotNone(m, f"{file}:{name} not found")
        return m.group(0)

    def test_helpers_escape_quotes(self):
        for file, name in self.HELPERS:
            body = self._fn_source(file, name)
            self.assertIn("&quot;", body, f"{file}:{name}")
            self.assertIn("&#39;", body, f"{file}:{name}")
            self.assertNotIn("textContent", body, f"{file}:{name}")

    def test_helpers_behave(self):
        import shutil
        import subprocess
        node = shutil.which("node")
        if not node:
            self.skipTest("node not installed")
        js = [self._fn_source("main.js", "_escHtml"), self._fn_source("main.js", "_escJs"),
              self._fn_source("reports.js", "escHtml")]
        js.append(r"""
const bad = `"'><img src=x onerror=alert(1)>&`;
const out = {html: _escHtml(bad), rep: escHtml(bad), js: _escJs(bad + "\\\n")};
process.stdout.write(JSON.stringify(out));
""")
        res = subprocess.run([node, "-e", "\n".join(js)], capture_output=True, text=True, timeout=30)
        self.assertEqual(res.returncode, 0, res.stderr)
        import json
        out = json.loads(res.stdout)
        for key in ("html", "rep"):
            for ch in "<>\"'":
                self.assertNotIn(ch, out[key], key)
        for ch in "\"'<>&\n":
            self.assertNotIn(ch, out["js"].replace("\\'", "").replace("\\x22", ""), repr(ch))

    def test_ai_reply_is_escaped_before_markdown(self):
        src = (APP_DIR / "static" / "supplementary.js").read_text(encoding="utf-8")
        body = src[src.index("function _renderBotText"):src.index("window.genieFmRunSql")]
        self.assertIn("html=_fmEscHtml(html)", body)

    def test_audit_badges_escape_values(self):
        src = (APP_DIR / "static" / "reports.js").read_text(encoding="utf-8")
        for fn in ("auditSeverityBadge", "auditCategoryBadge"):
            body = src[src.index("function " + fn):src.index("\n}", src.index("function " + fn))]
            self.assertIn("escHtml(", body, fn)


class TestRestOAuthSecretBinding(unittest.TestCase):
    def test_stored_oauth_secret_not_sent_to_other_url(self):
        import enterprise_sources as es
        import source_registry as sr
        oauth_types = [st for st in sr.ENTERPRISE if sr.rest_profile(st)
                       and "oauth2" in (sr.rest_profile(st).get("auth_types") or ["oauth2"])
                       and st != "servicenow"]
        if not oauth_types:
            self.skipTest("no OAuth REST profile")
        st = oauth_types[0]
        with patch("config_cache.get_config", return_value={"source": {"source_type": st, "server": "https://good.example.com"}}), \
             patch("secrets_helper.get_secret", return_value="stored-secret"):
            with self.assertRaisesRegex(ValueError, "saved source URL"):
                es._rest_session({"source_type": st, "server": "https://attacker.example",
                                  "api_auth_type": "oauth2", "username": "cid", "password": ""})
