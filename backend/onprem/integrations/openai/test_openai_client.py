import io
import json
import os
import unittest
from unittest.mock import patch
import urllib.error

from backend.onprem.integrations.openai.openai_client import OpenAIClient, OpenAIError


class OpenAIClientTests(unittest.TestCase):
    def setUp(self):
        self.client = OpenAIClient("test-api-key", "gpt-5.5", timeout=12)

    @staticmethod
    def response(text="Keep the verified bearer.", status="completed"):
        return {"status": status, "output": [
            {"type": "message", "content": [{"type": "output_text", "text": text}]},
        ]}

    def call_with(self, body):
        with patch("urllib.request.urlopen", return_value=io.BytesIO(json.dumps(body).encode())):
            return self.client.generate_text("Inspect the network")

    def test_request_contract_and_text(self):
        with patch("urllib.request.urlopen", return_value=io.BytesIO(json.dumps(self.response()).encode())) as call:
            result = self.client.generate_text("Inspect the network", "Answer in Traditional Chinese")
        self.assertEqual(result, "Keep the verified bearer.")
        request = call.call_args.args[0]
        self.assertEqual(request.full_url, "https://api.openai.com/v1/responses")
        self.assertEqual(request.get_header("Authorization"), "Bearer test-api-key")
        self.assertEqual(call.call_args.kwargs["timeout"], 12)
        payload = json.loads(request.data)
        self.assertEqual(payload["model"], "gpt-5.5")
        self.assertEqual(payload["input"], "Inspect the network")
        self.assertEqual(payload["instructions"], "Answer in Traditional Chinese")
        self.assertEqual(payload["max_output_tokens"], 2048)
        self.assertEqual(payload["reasoning"], {"effort": "medium"})

    def test_environment_and_defaults(self):
        with patch.dict(os.environ, {"OPENAI_API_KEY": "test-key"}, clear=True):
            client = OpenAIClient.from_env()
        self.assertEqual(client.model, "gpt-5.5")
        self.assertEqual(client._api_key, "test-key")
        with patch.dict(os.environ, {"OPENAI_API_KEY": "test-key", "OPENAI_MODEL": "gpt-6-luna"}, clear=True), \
                patch("urllib.request.urlopen") as transport, self.assertRaisesRegex(OpenAIError, "Only OPENAI_MODEL=gpt-5.5"):
            OpenAIClient.from_env()
        transport.assert_not_called()
        with patch.dict(os.environ, {}, clear=True), self.assertRaises(OpenAIError):
            OpenAIClient.from_env()

    def test_bad_configuration_is_rejected_before_network(self):
        with patch("urllib.request.urlopen") as call:
            cases = (("", "gpt-5.5", 30), ("key", "", 30), ("key", "gpt-6-luna", 30),
                     ("key", "gpt-5.5", float("nan")), ("key", "gpt-5.5", 0), ("key\ninvalid", "gpt-5.5", 30))
            for key, model, timeout in cases:
                with self.assertRaises(OpenAIError):
                    OpenAIClient(key, model, timeout)
            with self.assertRaises(OpenAIError):
                self.client.generate_text(" ")
            call.assert_not_called()

    def test_incomplete_empty_and_malformed_responses_fail(self):
        for body in ({}, [], self.response(status="incomplete"), self.response(text=""), {"output": [None]}):
            with self.subTest(body=body), self.assertRaises(OpenAIError):
                self.call_with(body)

    def test_upstream_errors_do_not_expose_body_key_or_prompt(self):
        errors = (urllib.error.HTTPError("url", 429, "test-api-key", {}, io.BytesIO(b"private prompt")),
                  urllib.error.URLError("test-api-key"), TimeoutError("private prompt"))
        for error in errors:
            with patch("urllib.request.urlopen", side_effect=error), self.assertRaises(OpenAIError) as caught:
                self.client.generate_text("private prompt")
            self.assertNotIn("test-api-key", str(caught.exception))
            self.assertNotIn("private prompt", str(caught.exception))

    def test_transient_timeout_is_retried_once(self):
        client = OpenAIClient("test-api-key", "gpt-5.5", timeout=12, max_retries=1, retry_backoff_seconds=0)
        response = io.BytesIO(json.dumps(self.response()).encode())
        with patch("urllib.request.urlopen", side_effect=[TimeoutError("private"), response]) as call:
            self.assertEqual(client.generate_text("hello"), "Keep the verified bearer.")
        self.assertEqual(call.call_count, 2)

    def test_nonretryable_http_error_is_not_retried(self):
        client = OpenAIClient("test-api-key", "gpt-5.5", max_retries=2, retry_backoff_seconds=0)
        error = urllib.error.HTTPError("url", 400, "bad", {}, io.BytesIO(b"private"))
        with patch("urllib.request.urlopen", side_effect=error) as call, self.assertRaises(OpenAIError):
            client.generate_text("hello")
        self.assertEqual(call.call_count, 1)


if __name__ == "__main__":
    unittest.main()
