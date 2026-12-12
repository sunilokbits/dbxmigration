"""Remaining low-severity items: operator admin emails, Secure session cookie,
no service-principal identity fallback, UC-only landing path, explicit
Bronze/Silver retention, archived run history, escaped error text."""

import os
import re
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import security  # noqa: E402

APP_DIR = Path(__file__).resolve().parents[1]
REPO_DIR = APP_DIR.parent


def _user(role, email=None):
    return {"email": email or f"{role.lower()}@contoso.com", "role": role, "display_name": role}


class TestOperatorAdminEmails(unittest.TestCase):
    def test_app_yml_forces_no_one(self):
        text = (REPO_DIR / "app.yml").read_text(encoding="utf-8")
        m = re.search(r"- name: APP_ADMIN_EMAILS\s*\n\s*value:\s*\"([^\"]*)\"", text)
        self.assertIsNotNone(m)
        self.assertEqual(m.group(1), "")

    def test_ci_injects_per_environment(self):
        ci = (REPO_DIR / ".github" / "workflows" / "cicd.yml").read_text(encoding="utf-8")
        self.assertEqual(ci.count("APP_ADMIN_EMAILS: ${{ vars.APP_ADMIN_EMAILS }}"), 2)


class TestSessionCookie(unittest.TestCase):
    def test_secure_only_on_apps(self):
        import app as flask_app
        # Local test run: plain http dev server, so not Secure.
        self.assertFalse(flask_app.app.config["SESSION_COOKIE_SECURE"])
        src = (APP_DIR / "app.py").read_text(encoding="utf-8")
        self.assertIn('app.config["SESSION_COOKIE_SECURE"] = bool(', src)
        self.assertTrue(flask_app.app.config["SESSION_COOKIE_HTTPONLY"])


class TestNoServicePrincipalIdentity(unittest.TestCase):
    def _me(self, user_name, display_name="Someone"):
        return SimpleNamespace(user_name=user_name, display_name=display_name, id="1",
                               emails=[], groups=[])

    def test_on_apps_without_user_token_returns_none(self):
        import identity
        import app as flask_app
        ws = MagicMock()
        with flask_app.app.test_request_context("/api/v1/x"), \
             patch.dict(os.environ, {"DATABRICKS_APP_NAME": "dbxmigration"}), \
             patch.object(identity, "_get_workspace_client", return_value=ws):
            self.assertIsNone(identity._fetch_user_from_sdk())
        ws.current_user.me.assert_not_called()

    def test_local_service_principal_skipped(self):
        import identity
        import app as flask_app
        ws = MagicMock()
        ws.current_user.me.return_value = self._me("8f2c1d9e-1111-2222-3333-444455556666", "ci-deployer")
        env = {k: v for k, v in os.environ.items() if k not in ("DATABRICKS_APP_NAME", "DATABRICKS_APP_PORT")}
        with flask_app.app.test_request_context("/api/v1/x"), \
             patch.dict(os.environ, env, clear=True), \
             patch.object(identity, "_get_workspace_client", return_value=ws):
            self.assertIsNone(identity._fetch_user_from_sdk())

    def test_local_developer_identity_used(self):
        import identity
        import app as flask_app
        ws = MagicMock()
        ws.current_user.me.return_value = self._me("dev@contoso.com", "Dev")
        env = {k: v for k, v in os.environ.items() if k not in ("DATABRICKS_APP_NAME", "DATABRICKS_APP_PORT")}
        with flask_app.app.test_request_context("/api/v1/x"), \
             patch.dict(os.environ, env, clear=True), \
             patch.object(identity, "_get_workspace_client", return_value=ws), \
             patch.object(identity, "_resolve_role", return_value="Viewer"):
            self.assertEqual(identity._fetch_user_from_sdk()["email"], "dev@contoso.com")


class TestLandingPath(unittest.TestCase):
    def test_uc_paths_allowed(self):
        for p in ("/Volumes/dev_volumes/hr/landing", "abfss://landing@acct.dfs.core.windows.net/hr"):
            self.assertEqual(security.check_landing_path(f"  {p} "), p)

    def test_dbfs_paths_rejected(self):
        for p in ("/mnt/landing", "/MNT/landing", "/mnt", "dbfs:/mnt/landing", "dbfs:/tmp/x", "/dbfs/mnt/x", "", "  "):
            with self.assertRaises(ValueError, msg=p):
                security.check_landing_path(p)

    def test_default_from_env_then_config(self):
        with patch.dict(os.environ, {"LANDING_PATH": "/Volumes/a/b/landing"}):
            self.assertEqual(security.default_landing_path(), "/Volumes/a/b/landing")
        with patch.dict(os.environ, {"LANDING_PATH": ""}), \
             patch("config_cache.get_config", return_value={"volume_path": "/Volumes/c/d/landing"}):
            self.assertEqual(security.default_landing_path(), "/Volumes/c/d/landing")

    def test_no_dbfs_mount_defaults_left(self):
        for rel in ("routes/workflow.py", "routes/medallion.py", "metadata_notebooks.py",
                    "workflow_manager.py"):
            self.assertNotIn('"/mnt/landing"', (APP_DIR / rel).read_text(encoding="utf-8"), rel)
        orch = (REPO_DIR / "src" / "notebooks" / "00_Meta_Orchestrator.py").read_text(encoding="utf-8")
        self.assertNotIn('"/mnt/landing"', orch)
        self.assertIn('startswith(("/mnt/", "dbfs:", "/dbfs"))', orch)

    def test_generator_rejects_mount(self):
        from metadata_notebooks import generate_metadata_notebooks
        with self.assertRaises(ValueError):
            generate_metadata_notebooks(catalog="m", schema="s", landing_path="/mnt/landing")

    def test_routes_reject_mount(self):
        import app as flask_app
        client = flask_app.app.test_client()
        with patch("routes.auth.get_current_user", return_value=_user("Developer")):
            for url in ("/api/v1/workflow/notebooks/generate", "/api/v1/workflow/notebooks/deploy"):
                resp = client.post(url, json={"landing_path": "/mnt/landing"})
                self.assertEqual(resp.status_code, 400, url)
                self.assertIn("Unity Catalog", resp.get_json()["error"])

    def test_route_accepts_volume(self):
        import app as flask_app
        client = flask_app.app.test_client()
        with patch("routes.auth.get_current_user", return_value=_user("Developer")), \
             patch("metadata_notebooks.generate_metadata_notebooks",
                   return_value={"success": True, "notebooks": []}) as gen:
            resp = client.post("/api/v1/workflow/notebooks/generate",
                               json={"landing_path": "/Volumes/v/hr/landing", "catalog": "m"})
        self.assertEqual(resp.status_code, 200, resp.get_json())
        self.assertEqual(gen.call_args.kwargs["landing_path"], "/Volumes/v/hr/landing")


class TestRetention(unittest.TestCase):
    def _code(self, mode):
        from metadata_notebooks import generate_metadata_notebooks
        out = generate_metadata_notebooks(catalog="m", schema="s", landing_path="/Volumes/v/s/landing",
                                          pipeline_mode=mode)
        return "\n".join(nb["code"] for nb in out["notebooks"])

    def test_standard_mode_sets_retention(self):
        code = self._code("standard")
        self.assertIn("ALTER TABLE {bronze_table} SET TBLPROPERTIES (", code)
        self.assertIn("ALTER TABLE {silver_table} SET TBLPROPERTIES (", code)
        self.assertIn("'delta.deletedFileRetentionDuration' = 'interval 30 days'", code)
        self.assertIn("'delta.deletedFileRetentionDuration' = 'interval 7 days'", code)

    def test_dlt_mode_sets_retention(self):
        code = self._code("dlt")
        self.assertIn('"delta.logRetentionDuration": "interval 90 days"', code)
        self.assertIn('"delta.logRetentionDuration": "interval 30 days"', code)


class TestRunHistoryArchive(unittest.TestCase):
    def _clean(self, fail_archive_for=()):
        import app as flask_app
        import workflow_manager as wfm
        sql_log = []

        def fake_exec(sql, wait_timeout="30s"):
            sql_log.append(sql)
            if sql.startswith("CREATE TABLE") and any(f"`{t}`" in sql.split(" AS ")[1] for t in fail_archive_for):
                return {"status": {"state": "FAILED", "error": {"message": "no permission"}}}
            return {"status": {"state": "SUCCEEDED"}}

        client = flask_app.app.test_client()
        with patch("routes.auth.get_current_user", return_value=_user("Admin")), \
             patch.object(wfm, "_exec_sql", side_effect=fake_exec), \
             patch.object(wfm, "_fqn", side_effect=lambda t: f"`m`.`s`.`{t}`"), \
             patch.object(wfm, "_delete_dlt_pipelines_for_groups"), \
             patch("audit.log_action"):
            with client.session_transaction() as s:
                s["role"] = "Admin"
            resp = client.post("/api/v1/settings/clean-metadata",
                               json={"clean_tables": True, "clean_adls": False})
        return resp, sql_log

    def test_history_archived_before_delete(self):
        import workflow_manager as wfm
        resp, sql_log = self._clean()
        self.assertEqual(resp.status_code, 200, resp.get_json())
        for tbl in (wfm.TBL_JOBS_HISTORY, wfm.TBL_RUNS_LOG, wfm.TBL_SCH_HISTORY):
            ctas = next(i for i, s in enumerate(sql_log)
                        if s.startswith(f"CREATE TABLE `m`.`s`.`{tbl}_archive_"))
            delete = sql_log.index(f"DELETE FROM `m`.`s`.`{tbl}`")
            self.assertLess(ctas, delete, tbl)

    def test_history_kept_if_archive_fails(self):
        import workflow_manager as wfm
        resp, sql_log = self._clean(fail_archive_for=(wfm.TBL_RUNS_LOG,))
        self.assertEqual(resp.status_code, 200)
        self.assertNotIn(f"DELETE FROM `m`.`s`.`{wfm.TBL_RUNS_LOG}`", sql_log)
        self.assertIn(f"DELETE FROM `m`.`s`.`{wfm.TBL_JOBS_HISTORY}`", sql_log)
        self.assertTrue(any("could not archive" in line for line in resp.get_json()["log"]))


class TestErrorTextEscaped(unittest.TestCase):
    RAW = re.compile(r"innerHTML.*(\+\s*e\.message\s*\+|\$\{e\.message\}|\+\(\w+\.error\|\||\$\{\w+\.error\|\|)")

    def test_no_raw_error_text_in_html(self):
        for name in ("main.js", "discovery.js", "preflight.js"):
            for n, line in enumerate((APP_DIR / "static" / name).read_text(encoding="utf-8").splitlines(), 1):
                self.assertIsNone(self.RAW.search(line), f"{name}:{n}: {line.strip()[:120]}")


if __name__ == "__main__":
    unittest.main()
