"""Model gateway: dynamic allowlist, display names, param retry, credential + model fallback."""

import os
import sys
import unittest
from unittest.mock import patch, MagicMock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import model_gateway as mg

LIVE = [{"name": "databricks-claude-opus-5-5", "task": "llm/v1/chat", "chat": True},
        {"name": "databricks-claude-opus-5", "task": "llm/v1/chat", "chat": True},
        {"name": "databricks-claude-sonnet-5", "task": "llm/v1/chat", "chat": True},
        {"name": "databricks-gte-large-en", "task": "llm/v1/embeddings", "chat": False},
        {"name": "my-custom-endpoint", "task": "llm/v1/chat", "chat": True}]


def _resp(code, body=None, text=""):
    r = MagicMock()
    r.status_code = code
    r.json.return_value = body or {}
    r.text = text
    return r


OK = {"choices": [{"message": {"content": [{"type": "reasoning", "summary": "x"}, {"type": "text", "text": "hi"}]}}],
      "usage": {"total_tokens": 5}}


@patch.object(mg, "live_endpoints", return_value=LIVE)
@patch.object(mg, "_host", return_value="https://h")
@patch.object(mg, "_tokens", return_value=["sp", "pat"])
class TestGateway(unittest.TestCase):
    def test_new_pay_per_token_models_are_allowed_custom_ones_are_not(self, *_):
        from security import allowed_model_endpoints
        a = allowed_model_endpoints()
        self.assertIn("databricks-claude-opus-5-5", a)
        self.assertNotIn("my-custom-endpoint", a)
        names = [m["name"] for m in mg.chat_models()]
        self.assertEqual(names[0], "databricks-claude-opus-5-5")
        self.assertNotIn("databricks-gte-large-en", names)

    def test_display_name(self, *_):
        self.assertEqual(mg.display_name("databricks-claude-opus-5-5"), "Claude Opus 5.5")
        self.assertEqual(mg.display_name("databricks-claude-haiku-4-5"), "Claude Haiku 4.5")
        self.assertEqual(mg.display_name("databricks-gpt-oss-120b"), "GPT OSS 120b")

    def test_sp_forbidden_then_pat_works(self, *_):
        calls = []

        def post(url, json, headers, **kw):
            calls.append(headers["Authorization"])
            return _resp(403, text="PERMISSION_DENIED") if headers["Authorization"] == "Bearer sp" else _resp(200, OK)

        with patch.object(mg.requests, "post", side_effect=post):
            out = mg.invoke("databricks-claude-opus-5-5", {"messages": [], "temperature": 0.1})
        self.assertEqual((out["endpoint"], out["text"], out["note"]), ("databricks-claude-opus-5-5", "hi", ""))
        self.assertEqual(calls, ["Bearer sp", "Bearer pat"])

    def test_temperature_rejected_is_dropped(self, *_):
        bodies = []

        def post(url, json, headers, **kw):
            bodies.append(dict(json))
            if "temperature" in json:
                return _resp(400, text="temperature is not supported for this model")
            return _resp(200, OK)

        with patch.object(mg.requests, "post", side_effect=post):
            out = mg.invoke("databricks-claude-opus-5-5", {"messages": [], "temperature": 0.1})
        self.assertEqual(out["text"], "hi")
        self.assertNotIn("temperature", bodies[-1])

    def test_falls_back_to_next_model_with_note(self, *_):
        def post(url, json, headers, **kw):
            return _resp(404, text="ENDPOINT_NOT_FOUND") if "opus-5-5" in url else _resp(200, OK)

        with patch.object(mg.requests, "post", side_effect=post):
            out = mg.invoke("databricks-claude-opus-5-5", {"messages": []})
        self.assertEqual(out["endpoint"], "databricks-claude-opus-5")
        self.assertIn("Claude Opus 5.5 could not be used", out["note"])

    def test_all_fail_raises_without_bodies(self, *_):
        with patch.object(mg.requests, "post", return_value=_resp(403, text="secret-ish body")):
            with self.assertRaises(mg.ModelError) as cm:
                mg.invoke("databricks-claude-opus-5", {"messages": []})
        self.assertNotIn("secret-ish", str(cm.exception))
        self.assertIn("HTTP 403", str(cm.exception))

    def test_unknown_endpoint_rejected(self, *_):
        with self.assertRaises(ValueError):
            mg.invoke("my-custom-endpoint", {"messages": []})


if __name__ == "__main__":
    unittest.main()
