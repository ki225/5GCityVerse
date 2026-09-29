"""Internal AF notification receiver; never an SMF policy callback.

Internal management guard only when NRF OAuth is disabled. Operator must supply
two secret env values and exact PCF source IPs; no public listener assumption.
"""
import argparse
import hashlib
import hmac
import ipaddress
import json
import os
import re
import sqlite3
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


class CallbackStore:
    def __init__(self, path, signing_secret, pcf_ips, resource_base=None):
        if len(signing_secret) < 32 or not pcf_ips:
            raise ValueError("Callback secret and exact PCF IP allowlist required")
        self.path, self.secret = str(path), signing_secret.encode()
        self.peers = {str(ipaddress.ip_address(v)) for v in pcf_ips}
        self.resource_base = resource_base.rstrip("/") if resource_base else None
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as db:
            db.execute("CREATE TABLE IF NOT EXISTS actions (id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, uri TEXT)")
            db.execute("CREATE TABLE IF NOT EXISTS receipts (id TEXT, digest TEXT, body TEXT, observed REAL, UNIQUE(id,digest))")

    def connect(self):
        db = sqlite3.connect(self.path)
        db.execute("PRAGMA synchronous=FULL")
        return db

    def token(self, action_id, fingerprint):
        return hmac.new(self.secret, (action_id + ":" + fingerprint).encode(), hashlib.sha256).hexdigest()

    def register(self, action_id, fingerprint, uri=None):
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", action_id) or not re.fullmatch(r"[a-f0-9]{64}", fingerprint):
            raise ValueError("Invalid owned callback action")
        if uri is not None and not re.fullmatch(r"https?://[A-Za-z0-9.:-]+/npcf-policyauthorization/v1/app-sessions/[A-Za-z0-9_.:-]+", uri):
            raise ValueError("Invalid official owned URI")
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            old = db.execute("SELECT fingerprint,uri FROM actions WHERE id=?", (action_id,)).fetchone()
            if old and (old[0] != fingerprint or (old[1] and uri and old[1] != uri)):
                raise ValueError("Callback ownership cannot be rebound")
            db.execute("INSERT INTO actions VALUES (?,?,?) ON CONFLICT(id) DO UPDATE SET uri=COALESCE(excluded.uri,actions.uri)", (action_id, fingerprint, uri))
        return self.token(action_id, fingerprint)

    def receive(self, peer, action_id, token, body):
        if peer not in self.peers or len(body) > 65536:
            return 403
        with self.connect() as db:
            row = db.execute("SELECT fingerprint,uri FROM actions WHERE id=?", (action_id,)).fetchone()
            if not row or not hmac.compare_digest(token, self.token(action_id, row[0])):
                return 403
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
                    # Official PCF termination carries the server-assigned URI.
                    # This is correlation only; GET404/native absence still needed.
                    db.execute("UPDATE actions SET uri=? WHERE id=?", (uri, action_id))
                elif not row[1] or payload.get("evSubsUri") != row[1] + "/events-subscription":
                    return 409
            except (ValueError, UnicodeDecodeError):
                return 400
            digest = hashlib.sha256(body).hexdigest()
            db.execute("INSERT OR IGNORE INTO receipts VALUES (?,?,?,?)", (action_id, digest, body.decode(), time.time()))
        return 204  # Notification receipt only, NEVER installation/effect proof.

    def read(self, action_id):
        with self.connect() as db:
            row = db.execute("SELECT fingerprint,uri FROM actions WHERE id=?", (action_id,)).fetchone()
            if not row:
                return None
            receipts = [{"body": json.loads(body), "observedAt": at} for body, at in
                        db.execute("SELECT body,observed FROM receipts WHERE id=? ORDER BY observed", (action_id,))]
        return {"actionId": action_id, "fingerprint": row[0], "uri": row[1], "receipts": receipts}


def handler(store, admin_token):
    if len(admin_token) < 32:
        raise ValueError("Management secret required")
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass  # Paths contain capability tokens.

        def reply(self, code, payload=None):
            data = b"" if payload is None else json.dumps(payload).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.path == "/health":
                return self.reply(200, {"service": "onprem-af-callback", "auth": "internal-management-guard", "oauthClaimed": False})
            parts = self.path.split("/")
            if len(parts) == 4 and parts[1:3] == ["admin", "actions"]:
                if not hmac.compare_digest(self.headers.get("Authorization", ""), "Bearer " + admin_token):
                    return self.reply(403)
                record = store.read(parts[3])
                return self.reply(200 if record else 404, record)
            self.reply(404)

        def do_POST(self):
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 65536:
                    return self.reply(413)
                body = self.rfile.read(size)
                parts = self.path.split("/")
                if len(parts) == 4 and parts[1:3] == ["admin", "actions"]:
                    if not hmac.compare_digest(self.headers.get("Authorization", ""), "Bearer " + admin_token):
                        return self.reply(403)
                    value = json.loads(body)
                    token = store.register(parts[3], value["fingerprint"], value.get("uri"))
                    return self.reply(200, {"path": "/notifications/" + parts[3] + "/" + token})
                if len(parts) == 4 and parts[1] == "notifications":
                    return self.reply(store.receive(self.client_address[0], parts[2], parts[3], body))
                return self.reply(404)
            except (ValueError, KeyError, TypeError):
                self.reply(400)
    return Handler


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=9082)
    parser.add_argument("--state", default="/state/callback.sqlite")
    args = parser.parse_args()
    store = CallbackStore(args.state, os.environ.get("CITYVERSE_AF_CALLBACK_SECRET", ""),
                          os.environ.get("CITYVERSE_AF_PCF_IPS", "").split(","),
                          os.environ.get("CITYVERSE_AF_PCF_RESOURCE_BASE"))
    server = ThreadingHTTPServer((args.host, args.port), handler(store, os.environ.get("CITYVERSE_AF_ADMIN_TOKEN", "")))
    server.serve_forever()


if __name__ == "__main__":
    main()
