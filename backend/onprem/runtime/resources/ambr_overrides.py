"""Sessions whose AMBR an update_qos changed, kept in <state dir>/ambr-overrides.json (written atomically, like upf-slots.json).

A PDU session outlives its round (the next scenario reuses it), and so does the QER an update_qos set on it. Every such change
is noted here before it is sent, and put back to the default AMBR (DEFAULT_SESSION_AMBR_KBPS) when the round ends and, for a
round that never reached its end (cancelled, failed, backend restart), when the next round reuses the session. Only the
noted sessions are touched. A restore that fails keeps its note and is tried again at the next chance; a session that no
longer exists drops its note without an error.
"""
import asyncio
import json
import logging
import time
import os
from pathlib import Path

from backend.onprem.orchestration.managed_rounds.action_candidates import DEFAULT_SESSION_AMBR_KBPS

LOG = logging.getLogger(__name__)
# The SMF's complete answers for a session that was released (direct_qer.go); other texts, such as "admission not found" of the
# QER actuator, say nothing about the session and must not drop a note.
GONE = ("pdu session not found", "pdu session is no longer active")
RESTORE_TIMEOUT_SECONDS = 30  # total time one restore() may take, however many sessions are noted
UNREACHABLE_TEXT = "smf closed the direct qer request"


def is_gone(error):
    return (str(error) or "").strip().lower() in GONE


def is_unreachable(error):
    """The SMF cannot be reached (no socket, refused, timed out): the next session would only wait as long."""
    return isinstance(error, (OSError, TimeoutError)) or UNREACHABLE_TEXT in (str(error) or "").lower()


def overrides_for(context):
    """The records of this context (created on first use), or one already set on it."""
    existing = getattr(context, "ambr_overrides", None)
    if isinstance(existing, AmbrOverrides):
        return existing
    created = AmbrOverrides(context)
    try:
        context.ambr_overrides = created
    except AttributeError:
        pass
    return created


class AmbrOverrides:
    def __init__(self, context=None, state_file=None):
        self.context = context
        self._state_file = Path(state_file) if state_file else None
        self._rows = None

    @property
    def state_file(self):
        if self._state_file is None:
            journals = Path(self.context.settings.round_state_file).parent
            home = next((d for d in (journals.parent, journals) if (d / "ownership.json").is_file()), journals)
            self._state_file = home / "ambr-overrides.json"
        return self._state_file

    def _load(self):
        if self._rows is None:
            try:
                saved = json.loads(self.state_file.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                saved = []
            self._rows = [r for r in saved if isinstance(r, dict) and r.get("ueId") and type(r.get("pduSessionId")) is int] \
                if isinstance(saved, list) else []
        return self._rows

    def _save(self):
        path = self.state_file
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(path.name + ".tmp")
        temporary.write_text(json.dumps(self._load(), sort_keys=True, indent=2), encoding="utf-8")
        os.replace(temporary, path)

    def entries(self, ue=None):
        return [dict(r) for r in self._load() if ue is None or r["ueId"] == ue]

    def note(self, ue, session, kbps):
        """Record (before the change is sent) that this session's AMBR is, or may now be, `kbps`. Raises when it cannot be saved."""
        rows = self._load()
        rows[:] = [r for r in rows if (r["ueId"], r["pduSessionId"]) != (ue, session)]
        rows.append(dict(ueId=ue, pduSessionId=session, ambrKbps=kbps))
        try:
            self._save()
        except Exception:
            self._rows = None
            raise

    def drop(self, ue, session):
        rows = self._load()
        kept = [r for r in rows if (r["ueId"], r["pduSessionId"]) != (ue, session)]
        if len(kept) != len(rows):
            rows[:] = kept
            self._save()

    async def restore(self, supi_of, ue=None, timeout=None):
        """Put every noted session (of `ue` when given) back to the default AMBR through session_rates, the path update_qos uses.

        supi_of(ueId) -> supi. Returns [dict(ueId, pduSessionId, error)] of the restores that failed (their notes stay). Never raises.
        The whole restore takes at most `timeout` seconds (RESTORE_TIMEOUT_SECONDS); when the SMF cannot be reached or the time is
        used up, the remaining sessions are not tried and are reported as failed with their notes kept."""
        from backend.onprem.runtime.scenarios import decision_actions  # not at import: decision_actions imports the candidates

        failures = []
        try:
            todo = self.entries(ue)
        except Exception as error:
            return [dict(ueId=ue, pduSessionId=None, error=f"records unreadable: {error}")]
        deadline = time.monotonic() + (RESTORE_TIMEOUT_SECONDS if timeout is None else timeout)
        stopped = None
        for row in todo:
            if stopped:
                failures.append(dict(ueId=row["ueId"], pduSessionId=row["pduSessionId"], error=f"not tried: {stopped}"))
                continue
            try:
                rate = dict(uplinkKbps=DEFAULT_SESSION_AMBR_KBPS, downlinkKbps=DEFAULT_SESSION_AMBR_KBPS)
                try:
                    call = asyncio.ensure_future(
                        decision_actions.session_rates(dict(pduSessionId=row["pduSessionId"]), supi_of(row["ueId"]), rate))
                    finished, _ = await asyncio.wait({call}, timeout=max(0.0, deadline - time.monotonic()))
                    if not finished:
                        # session_rates waits for its socket thread when cancelled, so it is left to end by itself.
                        call.add_done_callback(lambda done: done.cancelled() or done.exception())
                        raise TimeoutError("restore time limit reached")
                    call.result()
                except Exception as error:
                    if is_unreachable(error):
                        stopped = str(error) or type(error).__name__
                        raise
                    if not is_gone(error):
                        raise
                    LOG.info("ambr_override_session_gone ue=%s session=%s", row["ueId"], row["pduSessionId"])
                self.drop(row["ueId"], row["pduSessionId"])
                LOG.info("ambr_override_restored ue=%s session=%s", row["ueId"], row["pduSessionId"])
            except Exception as error:
                text = str(error) or type(error).__name__
                LOG.warning("ambr_override_restore_failed ue=%s session=%s %s", row["ueId"], row["pduSessionId"], text)
                failures.append(dict(ueId=row["ueId"], pduSessionId=row["pduSessionId"], error=text[:300]))
        return failures
