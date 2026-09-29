"""Native free5GC v4.2.2 AMF/SMF OAM adapter.

Verified sources: AMF 02675d949f207a95379af458c7e80fabe802d728,
SMF 2232d2992f204207e58830ac8ee55bf0cd832f92 internal/sbi/processor/oam.go
(the submodule revisions in free5gc/free5gc v4.2.2).
SMF OAM does NOT populate Tunnel. This adapter never invents PFCP evidence.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
import json
from pathlib import Path
import sqlite3
import re
import time
from urllib.error import HTTPError
from urllib.parse import quote, unquote, urlsplit
from urllib.request import Request, urlopen

from backend.onprem_ue import BASE_IMSI, EvidenceUnavailable, timestamp


def sm_context_reference(value):
    """Preserve native UUID URNs; absolute API URLs contribute only a path ID.

    Pinned AMF prepends urn:uuid: to its SMF Location path component. Treating
    that opaque identifier as a URL would silently remove the urn scheme.
    The returned value is always quoted under the configured SMF origin.
    """
    if not isinstance(value, str):
        raise EvidenceUnavailable("AMF session lacks a reference")
    if value.startswith(("http://", "https://")):
        value = unquote(urlsplit(value).path.rstrip("/").split("/")[-1])
    if value in {".", ".."} or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9:._-]*", value):
        raise EvidenceUnavailable("Malformed SMF context reference")
    return value


class NativeOamAdapter:
    def __init__(self, amf_url: str, smf_url: str, token: str = "", fetch=None, reference_db: Path | None = None):
        self.amf_url, self.smf_url = amf_url.rstrip("/"), smf_url.rstrip("/")
        self.token = token
        self.fetch = fetch or self._fetch
        self.reference_db = reference_db
        self._references = {}
        if reference_db is not None:
            reference_db.parent.mkdir(parents=True, exist_ok=True)
            with sqlite3.connect(reference_db) as database:
                database.execute("CREATE TABLE IF NOT EXISTS smf_refs (origin TEXT, ref TEXT, supi TEXT, session_id TEXT, PRIMARY KEY(origin, ref))")

    def _known(self):
        if self.reference_db is None:
            return dict(self._references)
        with sqlite3.connect(self.reference_db) as database:
            return {ref: (supi, session) for ref, supi, session in database.execute("SELECT ref,supi,session_id FROM smf_refs WHERE origin=?", (self.smf_url,))}

    def _remember(self, ref, supi, session):
        if self.reference_db is None:
            self._references[ref] = (supi, session)
        else:
            with sqlite3.connect(self.reference_db) as database:
                database.execute("INSERT OR REPLACE INTO smf_refs VALUES (?,?,?,?)", (self.smf_url, ref, supi, session))

    def _forget(self, ref):
        if self.reference_db is None:
            self._references.pop(ref, None)
        else:
            with sqlite3.connect(self.reference_db) as database:
                database.execute("DELETE FROM smf_refs WHERE origin=? AND ref=?", (self.smf_url, ref))

    def _fetch(self, url):
        try:
            request = Request(url, headers={"Authorization": f"Bearer {self.token}"} if self.token else {})
            with urlopen(request, timeout=5) as response:
                return json.load(response)
        except HTTPError as exc:
            # Pinned SMF OAM returns JSON null (not generic router text) for a
            # missing reference. Only this exact response proves its release.
            if exc.code == 404 and "/ue-pdu-session-info/" in url and exc.read().strip() == b"null":
                return None
            raise EvidenceUnavailable("Native AMF/SMF OAM request failed") from None
        except Exception:
            raise EvidenceUnavailable("Native AMF/SMF OAM request failed") from None

    def collect(self, *, cancel=None, deadline=None):
        """Read current registered identities and join real SMF contexts.

        Restrict SMF requests to the configured origin; never follow an AMF
        supplied arbitrary URL. Retain all managed pool SUPIs, including stale
        generations, so a scale-down cannot hide residual registrations.
        """
        deadline = deadline or time.monotonic() + 12
        if (cancel is not None and cancel.is_set()) or time.monotonic() >= deadline:
            raise EvidenceUnavailable("Native OAM collection cancelled or timed out")
        if not self.amf_url or not self.smf_url:
            raise EvidenceUnavailable("AMF and SMF OAM URLs are required")
        health = self.fetch(f"{self.smf_url}/nsmf-oam/v1/")
        if not isinstance(health, dict) or health.get("status") != "Service Available":
            raise EvidenceUnavailable("Native SMF OAM capability probe failed")
        smf_capability_observed = timestamp()
        contexts = self.fetch(f"{self.amf_url}/namf-oam/v1/registered-ue-context")
        amf_observed = timestamp()
        # Pinned AMF declares a nil UEContexts slice; HTTP 200 serializes its
        # empty registered pool as JSON null, not []. HTTP failures still raise.
        if contexts is None:
            contexts = []
        if not isinstance(contexts, list):
            raise EvidenceUnavailable("AMF OAM returned an incompatible schema")
        pool = {f"imsi-{BASE_IMSI + index}" for index in range(1000)}
        contexts = [item for item in contexts if item.get("Supi") in pool and item.get("AccessType") == "3GPP_ACCESS"]
        if len(contexts) > 1000 or len({item['Supi'] for item in contexts}) != len(contexts):
            raise EvidenceUnavailable("Duplicate or excessive managed AMF contexts")
        active_refs = set()
        remember = []
        for context in contexts:
            for session in context.get("PduSessions") or []:
                ref = sm_context_reference(session.get("SmContextRef", ""))
                if not ref:
                    raise EvidenceUnavailable("AMF session lacks a reference")
                active_refs.add(ref)
                remember.append((self.smf_url, ref, context["Supi"], str(session["PduSessionId"])))
        if self.reference_db is None:
            self._references.update({ref: (supi, session) for _, ref, supi, session in remember})
        else:
            with sqlite3.connect(self.reference_db) as database:
                database.executemany("INSERT OR REPLACE INTO smf_refs VALUES (?,?,?,?)", remember)
        # Retain references absent from AMF until native SMF explicitly returns
        # 404. Backend restart does not lose these release obligations.
        residual_contexts = [{"Supi": supi, "PduSessions": [{"SmContextRef": ref, "PduSessionId": session}], "_residual": True}
                             for ref, (supi, session) in self._known().items() if ref not in active_refs]
        with ThreadPoolExecutor(max_workers=32) as executor:
            def collect_context(context):
                if cancel is not None and cancel.is_set() or time.monotonic() >= deadline:
                    raise EvidenceUnavailable("Native OAM collection cancelled or timed out")
                row = self._context(context)
                if row is not None:
                    row['amf']['observedAt'] = amf_observed
                return row
            futures = [executor.submit(collect_context, item) for item in [*contexts, *residual_contexts]]
            try:
                rows = [row for future in as_completed(futures, timeout=max(0.01, deadline - time.monotonic())) if (row := future.result()) is not None]
            except Exception:
                if cancel is not None:
                    cancel.set()
                for future in futures:
                    future.cancel()
                raise EvidenceUnavailable("Native OAM evidence collection failed or exceeded deadline") from None
        if (cancel is not None and cancel.is_set()) or time.monotonic() >= deadline:
            raise EvidenceUnavailable("Native OAM collection cancelled or timed out")
        observed = min((row['smf'].get('observedAt', smf_capability_observed) for row in rows), default=smf_capability_observed)
        return {"ues": rows, "sources": {
            "amf": {"available": True, "observedAt": amf_observed, "source": "free5gc-v4.2.2:namf-oam/v1"},
            "smf": {"available": True, "observedAt": observed, "source": "free5gc-v4.2.2:nsmf-oam/v1",
                    "inventoryComplete": False, "limitation": "Pinned SMF exposes individual references but no complete context inventory"}}}

    def _context(self, context):
        supi = context["Supi"]
        sessions = context.get("PduSessions") or []
        row = {"supi": supi, "amf": {"registered": not context.get("_residual", False), "observedAt": timestamp()}, "smf": {"sessionCount": len(sessions)}}
        if len(sessions) != 1:
            return row
        reference = sessions[0].get("SmContextRef", "")
        reference = sm_context_reference(reference)
        if not reference:
            raise EvidenceUnavailable("AMF session lacks SMF context reference")
        data = self.fetch(f"{self.smf_url}/nsmf-oam/v1/ue-pdu-session-info/{quote(reference, safe='')}")
        if data is None:
            self._forget(reference)
            return None if context.get("_residual") else row
        if not isinstance(data, dict) or data.get("Supi") != supi or str(data.get("PDUSessionID")) != str(sessions[0].get("PduSessionId")):
            raise EvidenceUnavailable("SMF OAM identity/session mismatch")
        row["smf"].update({"sessionId": str(data["PDUSessionID"]), "sst": int(data["Sst"]), "sd": data["Sd"],
                           "dnn": data["Dnn"], "ip": data["PDUAddress"], "established": data.get("UpCnxState") == "ACTIVATED",
                           "smContextRef": reference, "observedAt": timestamp()})
        return row


class CombinedEvidenceAdapter:
    """Use native OAM for AMF/SMF; independent collector proves UPF and UE path."""
    def __init__(self, native: NativeOamAdapter, data_plane):
        self.native, self.data_plane = native, data_plane

    def observe(self, generation):
        data = self.data_plane.observe(generation)
        native = self.native.collect()
        native_rows = {row["supi"]: row for row in native["ues"]}
        rows = {row["supi"]: row for row in data["ues"]}
        if len(rows) != len(data["ues"]) or len(native_rows) != len(native["ues"]):
            raise EvidenceUnavailable("Duplicate identity in native/collector data")
        for supi in set(rows) | set(native_rows):
            row = rows.setdefault(supi, {"supi": supi})
            nf = native_rows.get(supi, {})
            row["amf"] = nf.get("amf", {"registered": False})
            row["smf"] = nf.get("smf", {})
            # UPF identity comes from independent PFCP/session evidence, not
            # S-NSSAI-to-UPF desired configuration.
            upf = row.get("upf", {})
            if upf.get("sessionId") == row["smf"].get("sessionId") and upf.get("ip") == row["smf"].get("ip"):
                row["smf"]["upf"] = upf.get("upf")
        data["ues"] = list(rows.values())
        data["sources"].update(native["sources"])
        return data
