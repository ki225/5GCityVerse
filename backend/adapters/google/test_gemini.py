import io
import json
import os
import unittest
from unittest.mock import patch
import urllib.error

from backend.adapters.google.gemini import GeminiClient, GeminiError


class GeminiTests(unittest.TestCase):
    def setUp(self):
        self.client = GeminiClient("test-api-key", "gemini-test", timeout=12)

    @staticmethod
    def response(parts=None, finish="STOP"):
        return {"candidates": [{"finishReason": finish, "content": {
            "parts": parts or [{"text": "建議檢查即時指標。"}],
        }}]}

    def call_with(self, body):
        with patch("urllib.request.urlopen", return_value=io.BytesIO(json.dumps(body).encode())):
            return self.client.generate_text("檢查網路")

    def test_request_contract_and_text(self):
        with patch("urllib.request.urlopen", return_value=io.BytesIO(json.dumps(self.response()).encode())) as call:
            self.assertEqual(self.client.generate_text("檢查網路", "Answer in Traditional Chinese"), "建議檢查即時指標。")
        request = call.call_args.args[0]
        self.assertEqual(request.full_url, "https://generativelanguage.googleapis.com/v1beta/models/gemini-test:generateContent")
        self.assertNotIn("test-api-key", request.full_url)
        self.assertEqual(request.get_header("X-goog-api-key"), "test-api-key")
        self.assertEqual(call.call_args.kwargs["timeout"], 12)
        payload = json.loads(request.data)
        self.assertEqual(payload["contents"][0]["parts"][0]["text"], "檢查網路")
        self.assertEqual(payload["systemInstruction"]["parts"][0]["text"], "Answer in Traditional Chinese")

    def test_env_and_model_normalization(self):
        with patch.dict(os.environ, {"AI_PROVIDER": "gemini", "GEMINI_API_KEY": "test-key",
                                     "GEMINI_MODEL": "models/gemini-test"}, clear=True):
            self.assertEqual(GeminiClient.from_env().model, "gemini-test")
        with patch.dict(os.environ, {}, clear=True), self.assertRaises(GeminiError):
            GeminiClient.from_env()

    def test_ai_studio_key_alias_uses_supported_default_model(self):
        with patch.dict(os.environ, {"GOOGLE_AI_STUDIO_API_KEY": "studio-key"}, clear=True):
            client = GeminiClient.from_env()
        self.assertEqual(client.model, "gemini-3.6-flash")
        self.assertEqual(client._api_key, "studio-key")
        self.assertEqual(client.timeout, 45)
        self.assertEqual(client.max_retries, 1)

    def test_bad_configuration_is_rejected_before_network(self):
        with patch("urllib.request.urlopen") as call:
            for key, model, timeout in (("", "model", 30), ("key", "", 30),
                                        ("key", "model?key=secret", 30), ("key", "model", float("nan")),
                                        ("key", "model", 0), ("key\ninvalid", "model", 30)):
                with self.assertRaises(GeminiError):
                    GeminiClient(key, model, timeout)
            with self.assertRaises(GeminiError):
                self.client.generate_text(" ")
            call.assert_not_called()

    def test_thoughts_are_not_returned(self):
        self.assertEqual(self.call_with(self.response([
            {"thought": True, "text": "internal"}, {"text": "A"}, {"text": "B"},
        ])), "AB")

    def test_blocked_truncated_empty_and_malformed_responses_fail(self):
        for body in ({"promptFeedback": {"blockReason": "SAFETY"}}, {}, [],
                     self.response(finish="MAX_TOKENS"), self.response([{"functionCall": {}}]),
                     {"candidates": [None]}):
            with self.subTest(body=body), self.assertRaises(GeminiError):
                self.call_with(body)

    def test_upstream_errors_do_not_expose_body_or_key(self):
        for error in (urllib.error.HTTPError("url", 429, "test-api-key", {}, io.BytesIO(b"private prompt")),
                      urllib.error.URLError("test-api-key"), TimeoutError("private prompt")):
            with patch("urllib.request.urlopen", side_effect=error), self.assertRaises(GeminiError) as caught:
                self.client.generate_text("private prompt")
            self.assertNotIn("test-api-key", str(caught.exception))
            self.assertNotIn("private prompt", str(caught.exception))

    def test_transient_timeout_is_retried_once(self):
        client = GeminiClient("test-api-key", "gemini-test", timeout=12,
                               max_retries=1, retry_backoff_seconds=0)
        response = io.BytesIO(json.dumps(self.response()).encode())
        with patch("urllib.request.urlopen", side_effect=[TimeoutError("private"), response]) as call:
            self.assertEqual(client.generate_text("hello"), "建議檢查即時指標。")
        self.assertEqual(call.call_count, 2)

    def test_nonretryable_http_error_is_not_retried(self):
        client = GeminiClient("test-api-key", "gemini-test", max_retries=2,
                               retry_backoff_seconds=0)
        error = urllib.error.HTTPError("url", 400, "bad", {}, io.BytesIO(b"private"))
        with patch("urllib.request.urlopen", side_effect=error) as call, self.assertRaises(GeminiError):
            client.generate_text("hello")
        self.assertEqual(call.call_count, 1)

    def test_invalid_json_fails(self):
        with patch("urllib.request.urlopen", return_value=io.BytesIO(b"not-json")), self.assertRaises(GeminiError):
            self.client.generate_text("hello")


if __name__ == "__main__":
    unittest.main()
