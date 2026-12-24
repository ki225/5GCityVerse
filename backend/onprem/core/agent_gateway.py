"""The one exit for agent calls: a call gets its id here before any check, cache lookup or transport.

A call is reported as received first and finished once, so a refused or cached call leaves the same trail as one that ran.
Reports go to the sink of the current context (recording()), else to the log. They carry ids, names and outcomes, never
arguments, prompts or results. The current call is a context variable: tasks and to_thread workers inherit their parent, and
nothing is kept here once a call has ended.
"""
import asyncio
import json
import logging
import re
import time
from contextlib import contextmanager
from contextvars import ContextVar
from functools import wraps
from itertools import count
from uuid import uuid4

from backend.onprem.core import agent_telemetry

LOG = logging.getLogger("uvicorn.error.agent_gateway")
ATTEMPT_HEADER = "X-Client-Request-Id"  # an opaque random id

_CURRENT = ContextVar("agent_gateway_call", default=None)
_SINK = ContextVar("agent_gateway_sink", default=None)
_KUBECTL_RETRY = ContextVar("kubectl_retry", default=0)


class CallDenied(RuntimeError):
    """The gateway refused a call before anything ran."""


class EvidenceExpired(CallDenied):
    code = "evidence_expired"


def evidence_expired(expires):
    return expires is not None and (type(expires) not in (int, float) or not time.time() < expires < float("inf"))


def begin_write():
    """Recheck after waiting for resources. Once started, the operation and its compensation must finish."""
    gate = _CURRENT.get()
    if gate is not None and gate.expires_at is not None:
        if evidence_expired(gate.expires_at):
            raise EvidenceExpired("Decision evidence expired before the first write")
        gate.expires_at = None


class GatewayUnavailable(CallDenied):
    """The gateway takes no calls now, so nothing may go out around it either."""

    code = "gateway_unavailable"


_closed = None  # why the gateway takes no calls; None while it is open


def open_gateway():
    """The application owns the gateway: it opens it when its stores are ready and closes it before it stops its workers."""
    global _closed
    _closed = None


def close_gateway(reason):
    global _closed
    _closed = reason


def require_open(parent=None):
    """GatewayUnavailable while closed. What runs under an admitted action still goes out: a change that is half done, or
    the compensation of a failed one, must be able to finish. A sink that fails does not close the gateway."""
    if _closed is None:
        return
    while parent is not None:
        if parent.kind == "action":
            return
        parent = parent.parent
    raise GatewayUnavailable(f"The agent gateway is closed: {_closed}")


def _label(value):
    """Names and codes can come from the model or a remote answer: only plain identifiers are reported."""
    text = str(value)
    return text if re.fullmatch(r"[A-Za-z0-9_.:/-]{1,80}", text) else "invalid"


def _log(record):
    LOG.log(logging.INFO if record["event"].endswith(".finished") else logging.DEBUG, "agent_gateway %s",
            json.dumps(record, ensure_ascii=False, default=str))


@contextmanager
def recording(sink):
    """Send the reports of this context to sink(record). Worker threads report too, so the sink must be thread-safe and fast."""
    token = _SINK.set(sink)
    try:
        yield
    finally:
        _SINK.reset(token)


def _emit(event, fields):
    record = dict(agent_telemetry.safe_fields(fields), event=event, at=time.time())
    try:
        journalled = agent_telemetry.record(record)
        sink = _SINK.get()
        if sink is not None or not journalled:
            (sink or _log)(record)
    except Exception:  # a broken sink must not change what the call does
        LOG.warning("agent_gateway sink failed")


def _failure(error):
    """(outcome, reason) of a raised error. Transport libraries have their own timeout classes, hence the name check."""
    reason = _label(getattr(error, "code", None) or type(error).__name__)
    if isinstance(error, (asyncio.CancelledError, GeneratorExit)):
        return "cancelled", reason
    cause = getattr(error, "reason", None)
    if isinstance(error, TimeoutError) or isinstance(cause, TimeoutError) or "Timeout" in type(error).__name__:
        return "timeout", reason
    return "failed", reason


class Entry:
    """One reported unit of work; the first settled outcome stands."""

    def __init__(self, **fields):
        self.id = uuid4().hex
        self.fields = fields
        self.outcome = self.reason = None

    def note(self, **details):
        self.fields.update(details)

    def settle(self, outcome, reason=None, **details):
        if self.outcome is None:
            self.outcome, self.reason = outcome, None if reason is None else _label(reason)
            self.note(**details)


class Call(Entry):
    def __init__(self, kind, name, parent, attributes):
        self.kind, self.parent = kind, parent
        self.expires_at = None
        self.attributes = {**(parent.attributes if parent else {}), **attributes}  # a child belongs to its parent's round
        super().__init__(kind=kind, name=_label(name), parentCallId=parent.id if parent else None, **self.attributes)
        self.note(callId=self.id)
        self.attempts = count(1)  # next() is atomic: parallel tasks and worker threads never share a number
        self.reruns = count(0)  # how often the model loop ran under this call: 0 is the first run, the rest are retries


@contextmanager
def kubectl_retry(number):
    token = _KUBECTL_RETRY.set(number)
    try:
        yield
    finally:
        _KUBECTL_RETRY.reset(token)


class Attempt(Entry):
    def __init__(self, transport, target, parent, retry):
        super().__init__(transport=transport, target=_label(target))
        self.headers = {}
        if parent is not None:
            self.note(attemptId=self.id, callId=parent.id, number=next(parent.attempts),
                      retry=_KUBECTL_RETRY.get() if transport == "kubectl" else retry)
            self.headers = {ATTEMPT_HEADER: self.id}  # lets the receiver's log be matched to the attempt


@contextmanager
def _reported(entry, opened, closed):
    started = time.monotonic()
    with agent_telemetry.gateway_span(entry):
        if opened:
            _emit(opened, entry.fields)
        try:
            yield entry
        except BaseException as error:
            entry.settle(*_failure(error))
            raise
        finally:
            _emit(closed, dict(entry.fields, outcome=entry.outcome or "success", reason=entry.reason,
                               ms=round((time.monotonic() - started) * 1000, 1)))


def _admit(entry, parent):
    try:
        require_open(parent)
    except GatewayUnavailable as refusal:
        entry.settle("denied", refusal.code)
        raise


@contextmanager
def call(kind, name, **attributes):
    """Open one logical call; settle() it when it is refused, served from a cache or fails without raising."""
    entry = Call(kind, name, _CURRENT.get(), attributes)
    with _reported(entry, "call.received", "call.finished"):
        if kind == "action" and entry.parent is not None and entry.parent.kind != "action":
            entry.settle("denied", "agents_only_propose")
            raise CallDenied(f"{entry.parent.kind} calls may only propose changes, not run {entry.fields['name']}")
        _admit(entry, entry.parent)
        token = _CURRENT.set(entry)
        try:
            yield entry
        finally:
            _CURRENT.reset(token)


@contextmanager
def span(name, **attributes):
    """Local deterministic work of a round: reported as internal, never counted as a call."""
    with _reported(Entry(name=_label(name), **attributes), None, "span.finished") as entry:
        yield entry


def current():
    """The call this code runs under, None outside the gateway."""
    return _CURRENT.get()


def managed(kind, name):
    """Run an async function as one call. One that reports failure in its result settles current() itself."""
    def wrap(function):
        @wraps(function)
        async def run(*args, **kwargs):
            with call(kind, name):
                return await function(*args, **kwargs)
        return run
    return wrap


@contextmanager
def attempt(transport, target, *, retry=0):
    """One request leaving this process for the current call. Outside a call (monitors, teardown) nothing is reported."""
    parent = _CURRENT.get()
    entry = Attempt(transport, target, parent, retry)
    if parent is None:
        yield entry
    else:
        with _reported(entry, "attempt.started", "attempt.finished"):
            _admit(entry, parent)  # a retry of an open call is refused too once the gateway has closed
            yield entry


@contextmanager
def join(kind, name):
    """The open call of this kind when the caller already received the request, else a new one: one request, one id."""
    entry = _CURRENT.get()
    if entry is not None and entry.kind == kind:
        yield entry
    else:
        with call(kind, name) as entry:
            yield entry
