from __future__ import annotations

import hashlib

import ipaddress

import json

import re

import time

from backend.onprem.storage.journals.callbacks import CallbackRepository

class CallbackStore:
    def __init__(self, path, pcf_ips, resource_base=None):
        if not pcf_ips:
            raise ValueError("Exact PCF peer addresses required")
        self.peers = {str(ipaddress.ip_address(v)) for v in pcf_ips}
        self.resource_base = resource_base.rstrip("/") if resource_base else None
        self.repository = CallbackRepository(path)

    @staticmethod
    def correlation_id(action_id, fingerprint):
        """Public operation correlation, not a secret or proof of service effect."""
        return hashlib.sha256((action_id + ":" + fingerprint).encode()).hexdigest()

    def register(self, action_id, fingerprint, uri=None):
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", action_id) or not re.fullmatch(r"[a-f0-9]{64}", fingerprint):
            raise ValueError("Invalid callback action")
        if uri is not None and not re.fullmatch(r"https?://[A-Za-z0-9.:-]+/npcf-policyauthorization/v1/app-sessions/[A-Za-z0-9_.:-]+", uri):
            raise ValueError("Invalid callback URI")
        with self.repository.connection(write=True) as db:
            self.repository.bind_action(db, action_id, fingerprint, uri)
        return self.correlation_id(action_id, fingerprint)

    def receive(self, peer, action_id, correlation_id, body):
        if peer not in self.peers or len(body) > 65536:
            return 403
        with self.repository.connection(write=True) as db:
            row = self.repository.action(db, action_id)
            if not row or correlation_id != self.correlation_id(action_id, row[0]):
                return 403
            uri = None
            try:
                payload = json.loads(body)
                if not isinstance(payload, dict):
                    return 400
                if payload.get("termCause") == "PDU_SESSION_TERMINATION":
                    uri = payload.get("resUri", "")
                    if (not self.resource_base or not isinstance(uri, str) or not
                            re.fullmatch(re.escape(self.resource_base) + r"/app-sessions/[A-Za-z0-9_.:-]+", uri)
                            or (row[1] and row[1] != uri)):
                        return 409
                elif not row[1] or payload.get("evSubsUri") != row[1] + "/events-subscription":
                    return 409
            except (ValueError, UnicodeDecodeError):
                return 400
            self.repository.append_receipt(db, action_id, body.decode(), time.time(), uri=uri)
        return 204  # Receipt only; never installation/effect proof.

    def read(self, action_id):
        record = self.repository.read(action_id)
        if record is None:
            return None
        row, receipts = record
        return {"actionId": action_id, "fingerprint": row[0], "uri": row[1],
                "receipts": [{"body": json.loads(body), "observedAt": at} for body, at in receipts]}
