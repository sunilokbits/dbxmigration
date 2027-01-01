"""Tests for the /api/v1/settings/secrets endpoints (GET list, POST update).

Safety: _get_ws_client is patched at class level for EVERY test in this
file (not just the ones that call it directly), so no test here can ever
reach a real Databricks workspace, even if a more specific per-test mock
is wrong. Individual tests then layer get_secret/set_secret mocks on top
to control behavior precisely.
"""

import os
import sys
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


class TestSecretsSettingsRoutes(unittest.TestCase):
    """Admin-only, whitelisted, audited secret update endpoint."""

    @classmethod
    def setUpClass(cls):
        import app as flask_app
        cls.app = flask_app.app
        cls.app.config["TESTING"] = True

    def setUp(self):
        # Class-wide safety net: no test in this file can reach a real
        # workspace, regardless of what any individual test also patches.
        self._ws_patch = patch("secrets_helper._get_ws_client", return_value=None)
        self._ws_patch.start()
        self.addCleanup(self._ws_patch.stop)

    def _client_as(self, role):
        client = self.app.test_client()
        with client.session_transaction() as sess:
            sess["role"] = role
            sess["user"] = "test@test.com"
        return client

    @patch("routes.auth.get_current_user", return_value={"email": "viewer@test.com", "role": "Viewer", "display_name": "V"})
    def test_get_requires_admin(self, mock_user):
        client = self._client_as("Viewer")
        resp = client.get("/api/v1/settings/secrets")
        self.assertEqual(resp.status_code, 403)

    @patch("routes.auth.get_current_user", return_value={"email": "admin@test.com", "role": "Admin", "display_name": "A"})
    def test_get_lists_known_keys_without_values(self, mock_user):
        client = self._client_as("Admin")
        resp = client.get("/api/v1/settings/secrets")
        self.assertEqual(resp.status_code, 200)
        data = resp.get_json()
        self.assertTrue(data["success"])
        keys = {k["key"] for k in data["keys"]}
        self.assertIn("databricks-token", keys)
        self.assertIn("source-sql-password", keys)
        # 10 original keys + one separate secret per enterprise source system
        # (16 new; Microsoft SharePoint reuses source-sharepoint-password).
        import source_registry
        for src in source_registry.ENTERPRISE:
            self.assertIn(source_registry.secret_key(src), keys)
        # Plus the OAuth client secret for REST sources with an OAuth profile.
        oauth = [k for k in (source_registry.oauth_client_secret_key(s) for s in source_registry.ENTERPRISE) if k]
        self.assertEqual(oauth, ["source-servicenow-client-secret", "source-ms-dynamics-crm-client-secret"])
        self.assertNotIn("source-servicenow-client-id", keys)
        # 12 fixed keys: 2 app secrets + 10 built-in source passwords (incl. Oracle, Teradata)
        self.assertEqual(len(keys), 12 + len(source_registry.ENTERPRISE) + len(oauth))
        self.assertNotIn("value", str(data))

    @patch("routes.auth.get_current_user", return_value={"email": "admin@test.com", "role": "Admin", "display_name": "A"})
    def test_post_rejects_unknown_key(self, mock_user):
        client = self._client_as("Admin")
        resp = client.post("/api/v1/settings/secrets", json={"key": "not-a-real-key", "value": "x"})
        self.assertEqual(resp.status_code, 400)
        self.assertFalse(resp.get_json()["success"])

    @patch("routes.auth.get_current_user", return_value={"email": "admin@test.com", "role": "Admin", "display_name": "A"})
    def test_post_rejects_empty_value(self, mock_user):
        client = self._client_as("Admin")
        resp = client.post("/api/v1/settings/secrets", json={"key": "source-sql-password", "value": ""})
        self.assertEqual(resp.status_code, 400)
        self.assertFalse(resp.get_json()["success"])

    @patch("routes.auth.get_current_user", return_value={"email": "admin@test.com", "role": "Admin", "display_name": "A"})
    def test_post_rejects_replace_me_placeholder(self, mock_user):
        client = self._client_as("Admin")
        resp = client.post("/api/v1/settings/secrets", json={"key": "source-sql-password", "value": "REPLACE_ME"})
        self.assertEqual(resp.status_code, 400)
        self.assertFalse(resp.get_json()["success"])

    @patch("routes.auth.get_current_user", return_value={"email": "viewer@test.com", "role": "Viewer", "display_name": "V"})
    def test_post_rejects_non_admin(self, mock_user):
        client = self._client_as("Viewer")
        resp = client.post("/api/v1/settings/secrets", json={"key": "source-sql-password", "value": "real-pw"})
        self.assertEqual(resp.status_code, 403)

    @patch("routes.auth.get_current_user", return_value={"email": "admin@test.com", "role": "Admin", "display_name": "A"})
    @patch("audit.log_action")
    @patch("secrets_helper.store_secret", return_value=(True, "databricks", ""))
    def test_post_updates_whitelisted_key(self, mock_set, mock_log, mock_user):
        client = self._client_as("Admin")
        resp = client.post("/api/v1/settings/secrets", json={"key": "source-sql-password", "value": "real-pw"})
        self.assertEqual(resp.status_code, 200)
        self.assertTrue(resp.get_json()["success"])
        self.assertEqual(resp.get_json()["stored"], "databricks")
        mock_set.assert_called_once_with("source-sql-password", "real-pw")
        mock_log.assert_called_once()
        _, kwargs = mock_log.call_args
        self.assertEqual(kwargs.get("resource_id"), "source-sql-password")
        self.assertNotIn("real-pw", str(kwargs))


    @patch("routes.auth.get_current_user", return_value={"email": "admin@test.com", "role": "Admin", "display_name": "A"})
    @patch("audit.log_action")
    def test_post_reports_a_rejected_write(self, mock_log, mock_user):
        """A scope that rejects the write must not come back as 'saved' (it used to)."""
        ws = MagicMock()
        ws.secrets.put_secret.side_effect = RuntimeError("PERMISSION_DENIED: User does not have WRITE permission on scope")
        with patch("secrets_helper._get_ws_client", return_value=ws):
            resp = self._client_as("Admin").post("/api/v1/settings/secrets",
                                                 json={"key": "source-sql-password", "value": "real-pw"})
        d = resp.get_json()
        self.assertEqual(resp.status_code, 502)
        self.assertFalse(d["success"])
        self.assertIn("needs WRITE", d["error"])
        self.assertNotIn("real-pw", d["error"])

    @patch("routes.auth.get_current_user", return_value={"email": "admin@test.com", "role": "Admin", "display_name": "A"})
    @patch("audit.log_action")
    def test_post_writes_to_the_scope(self, mock_log, mock_user):
        ws = MagicMock()
        with patch("secrets_helper._get_ws_client", return_value=ws):
            resp = self._client_as("Admin").post("/api/v1/settings/secrets",
                                                 json={"key": "devops-pat", "value": "new-pat"})
        self.assertEqual(resp.get_json()["stored"], "databricks")
        ws.secrets.put_secret.assert_called_once()
        self.assertEqual(ws.secrets.put_secret.call_args.kwargs["key"], "devops-pat")


class TestStoreSecret(unittest.TestCase):
    def setUp(self):
        import secrets_helper as sh
        self.sh = sh
        self.addCleanup(lambda: [sh._cache.pop(k, None) for k in list(sh._cache) if k.endswith("/unit-test-key")])
        self.addCleanup(lambda: os.environ.pop("SECRET_UNIT_TEST_KEY", None))

    def test_failure_is_reported_and_not_cached(self):
        ws = MagicMock()
        ws.secrets.put_secret.side_effect = RuntimeError("PERMISSION_DENIED")
        with patch("secrets_helper._get_ws_client", return_value=ws):
            ok, where, err = self.sh.store_secret("unit-test-key", "v1")
        self.assertEqual((ok, where), (False, ""))
        self.assertIn("PERMISSION_DENIED", err)
        self.assertNotIn(f"{self.sh._SECRET_SCOPE}/unit-test-key", self.sh._cache)

    def test_missing_scope_is_created_then_written(self):
        ws = MagicMock()
        ws.secrets.put_secret.side_effect = [RuntimeError("RESOURCE_DOES_NOT_EXIST: scope"), None]
        with patch("secrets_helper._get_ws_client", return_value=ws):
            ok, where, _ = self.sh.store_secret("unit-test-key", "v2")
        self.assertEqual((ok, where), (True, "databricks"))
        ws.secrets.create_scope.assert_called_once()
        self.assertEqual(ws.secrets.put_secret.call_count, 2)
        self.assertEqual(self.sh._cache[f"{self.sh._SECRET_SCOPE}/unit-test-key"], "v2")

    def test_local_dev_keeps_value_in_memory(self):
        with patch("secrets_helper._get_ws_client", return_value=None):
            self.assertEqual(self.sh.store_secret("unit-test-key", "v3"), (True, "memory", ""))


class TestSecretVaultWiring(unittest.TestCase):
    ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

    def test_save_button_handler_is_valid_html(self):
        """JSON.stringify(key) inside a double-quoted onclick broke the Save button."""
        js = open(os.path.join(self.ROOT, "migration_utility", "static", "main.js"), encoding="utf-8").read()
        start = js.index("async function loadSecretVault(")
        body = js[start:js.index("async function saveSecretVaultItem(", start)]
        self.assertNotIn("saveSecretVaultItem('+JSON.stringify", body)
        self.assertIn('onclick="saveSecretVaultItem(this.dataset.key,this)"', body)

    def test_app_service_principal_can_write_the_scope(self):
        yml = open(os.path.join(self.ROOT, "resources", "migration_app.yml"), encoding="utf-8").read()
        import re
        perms = re.findall(r"scope: migration-studio\s*\n\s*key: [^\n]+\n\s*permission: (\w+)", yml)
        self.assertTrue(perms)
        self.assertEqual(set(perms), {"WRITE"})


if __name__ == "__main__":
    unittest.main()
