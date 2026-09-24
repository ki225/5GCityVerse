"""Gemini Developer API text adapter for the on-prem backend.

Uses Google AI Studio API keys. No AWS dependency or local model is required.
The on-prem HTTP server calls this adapter as part of its scenario workflow.
"""
from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
import re
import sys
import time
import urllib.error
import urllib.request


class GeminiError(RuntimeError):
    """A configuration, transport, or generation failure without secret details."""


class GeminiClient:
    def __init__(self, api_key: str, model: str, timeout: float = 45,
                 max_output_tokens: int = 2048, max_retries: int = 1,
                 retry_backoff_seconds: float = 1):
        if not api_key.strip() or any(c in api_key for c in "\r\n"):
            raise GeminiError("GOOGLE_AI_STUDIO_API_KEY or GEMINI_API_KEY is required and must be a single line")
        model = model.removeprefix("models/")
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]*", model):
            raise GeminiError("GEMINI_MODEL must be a model ID available to your API key")
        if not math.isfinite(timeout) or timeout <= 0:
            raise GeminiError("GEMINI_TIMEOUT_SECONDS must be finite and greater than zero")
        if not isinstance(max_output_tokens, int) or max_output_tokens <= 0:
            raise GeminiError("GEMINI_MAX_OUTPUT_TOKENS must be a positive integer")
        if not isinstance(max_retries, int) or max_retries < 0 or max_retries > 3:
            raise GeminiError("GEMINI_MAX_RETRIES must be an integer from zero through three")
        if not math.isfinite(retry_backoff_seconds) or retry_backoff_seconds < 0 or retry_backoff_seconds > 10:
            raise GeminiError("GEMINI_RETRY_BACKOFF_SECONDS must be finite from zero through ten")
        self._api_key = api_key.strip()
        self.model = model
        self.timeout = timeout
        self.max_output_tokens = max_output_tokens
        self.max_retries = max_retries
        self.retry_backoff_seconds = retry_backoff_seconds

    @classmethod
    def from_env(cls):
        if os.environ.get("AI_PROVIDER", "gemini") != "gemini":
            raise GeminiError("This adapter requires AI_PROVIDER=gemini")
        try:
            timeout = float(os.environ.get("GEMINI_TIMEOUT_SECONDS", "45"))
            tokens = int(os.environ.get("GEMINI_MAX_OUTPUT_TOKENS", "4096"))
            retries = int(os.environ.get("GEMINI_MAX_RETRIES", "1"))
            backoff = float(os.environ.get("GEMINI_RETRY_BACKOFF_SECONDS", "1"))
        except ValueError:
            raise GeminiError("Invalid Gemini timeout or output-token configuration") from None
        api_key = os.environ.get("GOOGLE_AI_STUDIO_API_KEY") or os.environ.get("GEMINI_API_KEY", "")
        return cls(api_key, os.environ.get("GEMINI_MODEL", "gemini-3.6-flash"), timeout, tokens, retries, backoff)

    def generate_text(self, prompt: str, system_instruction: str = "") -> str:
        if not isinstance(prompt, str) or not prompt.strip():
            raise GeminiError("A non-empty text prompt is required")
        payload = {
            "contents": [{"role": "user", "parts": [{"text": prompt}]}],
            "generationConfig": {"maxOutputTokens": self.max_output_tokens},
        }
        if system_instruction:
            payload["systemInstruction"] = {"parts": [{"text": system_instruction}]}
        request = urllib.request.Request(
            f"https://generativelanguage.googleapis.com/v1beta/models/{self.model}:generateContent",
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json", "x-goog-api-key": self._api_key},
            method="POST",
        )
        raw = self._send_with_retry(request)
        if len(raw) > 2 * 1024 * 1024:
            raise GeminiError("Gemini response exceeded the supported size")
        try:
            body = json.loads(raw)
            if not isinstance(body, dict):
                raise ValueError
            if (body.get("promptFeedback") or {}).get("blockReason"):
                raise GeminiError("Gemini blocked the prompt")
            candidates = body.get("candidates") or []
            if not candidates:
                raise GeminiError("Gemini returned no candidate")
            candidate = candidates[0]
            if candidate.get("finishReason") != "STOP":
                raise GeminiError("Gemini did not return a complete answer")
            parts = candidate["content"]["parts"]
            text = "".join(part["text"] for part in parts
                           if isinstance(part, dict) and not part.get("thought")
                           and isinstance(part.get("text"), str))
        except (ValueError, TypeError, KeyError, AttributeError, IndexError):
            raise GeminiError("Gemini returned an invalid response") from None
        if not text.strip():
            raise GeminiError("Gemini returned no answer text")
        return text

    def _send_with_retry(self, request: urllib.request.Request) -> bytes:
        for attempt in range(self.max_retries + 1):
            try:
                with urllib.request.urlopen(request, timeout=self.timeout) as response:
                    return response.read(2 * 1024 * 1024 + 1)
            except urllib.error.HTTPError as exc:
                retryable = exc.code in {408, 429} or 500 <= exc.code <= 599
                if not retryable or attempt >= self.max_retries:
                    # Never include the upstream body, request headers or prompt.
                    raise GeminiError(f"Gemini API returned HTTP {exc.code}") from None
            except (urllib.error.URLError, TimeoutError, OSError):
                if attempt >= self.max_retries:
                    raise GeminiError("Gemini API connection failed or timed out") from None
            if self.retry_backoff_seconds:
                time.sleep(self.retry_backoff_seconds * (attempt + 1))
        raise GeminiError("Gemini API connection failed or timed out")


def main():
    parser = argparse.ArgumentParser(description="Call Gemini using server-side environment credentials")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--prompt")
    source.add_argument("--prompt-file", type=Path)
    args = parser.parse_args()
    try:
        prompt = args.prompt if args.prompt_file is None else args.prompt_file.read_text(encoding="utf-8")
        print(GeminiClient.from_env().generate_text(prompt))
    except (GeminiError, OSError) as exc:
        print(f"Gemini request failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
