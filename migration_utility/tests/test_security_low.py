"""Low-severity hardening: role cache, report email, model endpoint allowlist,
run-as-user SQL, dev-login fallback, local server binding, audit retries."""

import json
import os
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import security  # noqa: E402

APP_DIR = Path(__file__).resolve().parents[1]


def _user(role, email=None):
    return {"email": email or f"{role.lower()}@contoso.com", "role": role, "display_name": role}


class TestRoleCache(unittest.TestCase):
    def test_ttl_is_short(self):
        import identity
        self.assertLessEqual(identity._CACHE_TTL, 60)

    def test_clear_is_case_insensitive(self):
        import identity
        identity._USER_CACHE["Pat@Contoso.com"] = {"role": "Admin", "_ts": 0}
        identity.clear_user_cache("pat@contoso.com")
        self.assertNotIn("Pat@Contoso.com", identity._USER_CACHE)

    def test_admin_role_change_clears_cache(self):
        src = (APP_DIR / "routes" / "admin.py").read_text(encoding="utf-8")
        self.assertEqual(src.count("clear_user_cache("), 3)

    def test_dev_fallback_disabled_on_databricks_apps(self):
        import identity
        import app as flask_app
        with flask_app.app.test_request_context("/api/v1/x"), \
             patch.dict(os.environ, {"DEV_USER_EMAIL": "dev@x.com", "DATABRICKS_APP_NAME": "dbxmigration"}), \
             patch.object(identity, "_extract_from_headers", return_value=None), \
             patch.object(identity, "_fetch_user_from_sdk", return_value=None):
            self.assertIsNone(identity.get_current_user())


class TestReportEmail(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import app as flask_app
        cls.app = flask_app.app
        cls.app.config["TESTING"] = True

    def setUp(self):
        from routes import reports
        reports._EMAIL_SENT.clear()
        p = patch.dict(os.environ, {"SMTP_HOST": "smtp.contoso.com", "SMTP_ALLOWED_DOMAINS": ""})
        p.start()
        self.addCleanup(p.stop)

    def _send(self, body, role="Developer"):
        smtp = MagicMock()
        with patch("routes.auth.get_current_user", return_value=_user(role)), \
             patch("routes.reports.get_config", return_value={}), \
             patch("smtplib.SMTP", return_value=smtp) as cls:
            smtp.__enter__.return_value = smtp
            resp = self.app.test_client().post("/api/v1/reports/email", json=body)
        return resp, smtp

    def test_own_domain_allowed_and_content_escaped(self):
        resp, smtp = self._send({"to": "boss@contoso.com", "jobs": [{"job_name": "<script>x</script>"}]})
        self.assertEqual(resp.status_code, 200, resp.get_json())
        sent = smtp.sendmail.call_args.args[2]
        self.assertNotIn("<script>x</script>", sent)

    def test_outside_domain_blocked(self):
        resp, smtp = self._send({"to": "someone@gmail.com"})
        self.assertEqual(resp.status_code, 403)
        smtp.sendmail.assert_not_called()

    def test_header_injection_and_lists_blocked(self):
        for to in ("a@contoso.com\r\nBcc: x@evil.com", "a@contoso.com, b@contoso.com", "not-an-email"):
            resp, smtp = self._send({"to": to})
            self.assertEqual(resp.status_code, 400, to)
            smtp.sendmail.assert_not_called()

    def test_subject_newlines_removed(self):
        resp, smtp = self._send({"to": "a@contoso.com", "subject": "Hi\r\nBcc: x@evil.com"})
        self.assertEqual(resp.status_code, 200)
        self.assertNotIn("\nBcc:", smtp.sendmail.call_args.args[2].split("\n\n")[0])

    def test_configured_domains(self):
        with patch.dict(os.environ, {"SMTP_ALLOWED_DOMAINS": "partner.com"}):
            resp, _ = self._send({"to": "x@partner.com"})
            self.assertEqual(resp.status_code, 200)
            resp, _ = self._send({"to": "x@contoso.com"})
            self.assertEqual(resp.status_code, 403)

    def test_rate_limit(self):
        from routes import reports
        for _ in range(reports._EMAIL_LIMIT):
            self.assertEqual(self._send({"to": "a@contoso.com"})[0].status_code, 200)
        self.assertEqual(self._send({"to": "a@contoso.com"})[0].status_code, 429)


class TestModelAllowlist(unittest.TestCase):
    def test_check(self):
        self.assertEqual(security.check_model_endpoint("databricks-claude-sonnet-5"), "databricks-claude-sonnet-5")
        with self.assertRaises(ValueError):
            security.check_model_endpoint("someone-elses-endpoint")
        with patch.dict(os.environ, {"ALLOWED_MODEL_ENDPOINTS": "custom-ep"}):
            self.assertEqual(security.check_model_endpoint("custom-ep"), "custom-ep")

    def test_matches_app_yml_resources(self):
        import re
        yml = (APP_DIR.parent / "app.yml").read_text(encoding="utf-8")
        declared = set(re.findall(r'serving_endpoint:\s*\n\s*name:\s*"([^"]+)"', yml))
        self.assertTrue(declared)
        self.assertEqual(declared, security.DEFAULT_MODEL_ENDPOINTS)

    def test_ai_converter_rejects_unknown_model(self):
        import ai_converter
        with self.assertRaises(ValueError):
            ai_converter._invoke_chat({"messages": []}, "not-allowed-endpoint")

    def test_fm_chat_rejects_unknown_endpoint(self):
        import app as flask_app
        with patch("routes.auth.get_current_user", return_value=_user("Viewer")):
            resp = flask_app.app.test_client().post("/api/v1/genie/fm/chat",
                                                    json={"endpoint": "evil-endpoint", "content": "hi"})
        self.assertEqual(resp.status_code, 400)


class TestRunAsUser(unittest.TestCase):
    def test_off_by_default(self):
        import app as flask_app
        with flask_app.app.test_request_context(headers={"x-forwarded-access-token": "user-tok"}), \
             patch.dict(os.environ, {"SQL_RUN_AS_USER": ""}):
            self.assertEqual(security.sql_user_token(), "")

    def test_on_uses_forwarded_token(self):
        import app as flask_app
        with flask_app.app.test_request_context(headers={"x-forwarded-access-token": "user-tok"}), \
             patch.dict(os.environ, {"SQL_RUN_AS_USER": "true"}):
            self.assertEqual(security.sql_user_token(), "user-tok")

    def test_custom_sql_runs_with_user_token(self):
        import app as flask_app
        inst = MagicMock()
        inst.execute_custom_sql.return_value = {"success": True}
        host = "https://adb-1.1.azuredatabricks.net"
        # app.before_request also resolves identity; keep it off the network.
        with patch("routes.auth.get_current_user", return_value=_user("Developer")), \
             patch("app.get_current_user", return_value=_user("Developer")), \
             patch.dict(os.environ, {"SQL_RUN_AS_USER": "true", "DATABRICKS_HOST": host}), \
             patch("routes.databricks._uc_creds", return_value=(host, "app-pat", "main", "default")), \
             patch("routes.databricks.UnityCatalogExecutor", return_value=inst) as ex:
            resp = flask_app.app.test_client().post(
                "/api/v1/unity-catalog/execute",
                json={"table_name": "__custom__", "warehouse_id": "w", "execute_sql": "SELECT 1"},
                headers={"x-forwarded-access-token": "user-tok"})
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(ex.call_args.args[1], "user-tok")


class TestMisc(unittest.TestCase):
    def test_dev_server_loopback_no_debugger(self):
        src = (APP_DIR / "app.py").read_text(encoding="utf-8")
        self.assertNotIn('app.run(host="0.0.0.0"', src)
        self.assertNotIn("debug=True", src)

    def test_esc_attr_quote_safe(self):
        js = (APP_DIR / "static" / "main.js").read_text(encoding="utf-8")
        line = next(l for l in js.splitlines() if l.startswith("function _escAttr"))
        self.assertIn("&#39;", line)
        self.assertIn("&gt;", line)

    def test_audit_failures_requeued_then_logged(self):
        # Writer threads left over from earlier route tests may requeue / log
        # their own events concurrently, so only look at this test's event.
        import audit
        audit._BUFFER.clear()
        ev = {"event_id": "requeue-test-1", "user_email": "u", "user_name": "", "action": "a", "resource_type": "",
              "resource_id": "", "details_json": "{}", "ip_address": "", "response_status": 0}

        def mine():
            with audit._BUFFER_LOCK:
                return [e for e in audit._BUFFER if e.get("event_id") == ev["event_id"]]

        def take_mine():
            with audit._BUFFER_LOCK:
                got = [e for e in audit._BUFFER if e.get("event_id") == ev["event_id"]]
                audit._BUFFER[:] = [e for e in audit._BUFFER if e.get("event_id") != ev["event_id"]]
            return got

        with patch("audit._fqn", return_value="c.s.audit_log"), \
             patch("audit.execute_write", side_effect=RuntimeError("down")):
            audit._write_events([dict(ev)])
            self.assertEqual(len(mine()), 1)
            self.assertEqual(mine()[0]["_attempts"], 1)
            with self.assertLogs("audit", level="ERROR") as logs:
                for _ in range(2):
                    audit._write_events(take_mine())
        self.assertEqual(mine(), [])
        fallback = [json.loads(l.split("AUDIT_FALLBACK ", 1)[1])["event_id"] for l in logs.output if "AUDIT_FALLBACK" in l]
        self.assertIn(ev["event_id"], fallback)

    def test_audit_partial_batch_only_requeues_unwritten(self):
        import audit
        audit._BUFFER.clear()
        import threading
        evs = [{"event_id": f"partial-{i}"} for i in range(3)]
        calls = {"n": 0}
        me = threading.get_ident()

        def flaky(sql, params):
            if threading.get_ident() != me:     # leftover writer threads from other tests
                raise RuntimeError("not this test")
            calls["n"] += 1
            if calls["n"] == 2:
                raise RuntimeError("blip")

        with patch("audit._fqn", return_value="c.s.audit_log"), patch("audit.execute_write", side_effect=flaky):
            audit._write_events(evs)
        with audit._BUFFER_LOCK:
            ids = [e["event_id"] for e in audit._BUFFER if str(e.get("event_id", "")).startswith("partial-")]
        self.assertEqual(ids, ["partial-1", "partial-2"])
        audit._BUFFER.clear()


if __name__ == "__main__":
    unittest.main()
