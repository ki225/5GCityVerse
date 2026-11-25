"""Request metadata shared by API handlers."""


def request_session_id(request):
    return (request.headers.get("x-cityverse-session-id")
            or request.headers.get("x-session-id") or "local-session")[:256]
