"""Common native HTTP transport restrictions."""
from urllib.request import HTTPRedirectHandler
from urllib.error import URLError
import errno
import time


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, request, fp, code, msg, headers, newurl):
        return None


def open_native_read(opener, request, timeout):
    """Retry a commissioned read's failed connection within one original budget.

    Callers must supply read-only routes, including any read implemented as POST.
    HTTP rejections, response timeouts and ambiguous disconnects propagate.
    """
    from backend.onprem.runtime.scenarios.engine import remaining_timeout
    deadline = time.monotonic() + remaining_timeout(timeout)
    retryable = {errno.ENETUNREACH, errno.EHOSTUNREACH, errno.ENETDOWN, errno.ECONNREFUSED}
    for attempt in range(3):
        remaining = remaining_timeout(deadline - time.monotonic())
        try:
            response = opener.open(request, timeout=remaining)
        except URLError as error:
            delay = .05 * (attempt + 1)
            if (attempt == 2 or getattr(error.reason, 'errno', None) not in retryable
                    or time.monotonic() + delay >= deadline):
                raise
            time.sleep(delay)
            continue
        if time.monotonic() >= deadline:
            response.close()
            raise TimeoutError('Native read connection completed after its original deadline')
        return response
