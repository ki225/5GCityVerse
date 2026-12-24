"""Public decision receipts. Raw agent transcripts and adapter diagnostics stay in the journal."""

_RECEIPTS = {
    "messages": {"agent", "phase", "startedAt", "seconds", "toolCalls", "attempts", "usage", "requests", "error",
                 "snapshotVersion", "capturedAt", "model", "consultedReferences", "callId"},
    "toolCalls": {"name", "callId", "ms", "resultBytes", "error"},
    "attempts": {"attempt", "seconds", "usage", "requests", "usageIncomplete", "error"},
    "usage": {"input_tokens", "output_tokens", "cached_tokens"},
}
_PRIVATE = {"prompt", "instructions", "arguments", "input", "output", "body", "headers", "authorization",
            "rawError", "diagnostic", "supi", "pduSessionId", "sessionId", "ueIp", "podUid", "applicationPodUid"}


def public_receipt(value, field=None):
    if field in ("error", "lastError", "partialErrors") and value:
        return "failed"
    if isinstance(value, list):
        return [public_receipt(row, field) for row in value if field not in _RECEIPTS or isinstance(row, dict)]
    if not isinstance(value, dict):
        return value
    allowed = _RECEIPTS.get(field)
    return {k: public_receipt(v, k) for k, v in value.items()
            if k not in _PRIVATE and (allowed is None or k in allowed)}
