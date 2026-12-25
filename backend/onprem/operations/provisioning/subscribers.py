"""Idempotent four-slice subscriber provisioning through WebConsole API.

Provisions exactly the commissioned roster (identity mapping SUPIs), or one
explicit pool index; it never writes the whole 1000-identity pool.

Run explicitly as an installation operation, never from a browser request.
Credentials come from a mounted Secret JSON file, never command-line flags.
"""

from __future__ import annotations

import argparse
import json
import os
import re
from copy import deepcopy
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen
from backend.onprem.core.decision_settings import SESSION_AMBR_MBPS
from backend.onprem.core.settings import BASE_IMSI, SLICES
def credentials(path: Path):
    groups = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(groups, list) or len(groups) != 4 or any(
        not isinstance(group, dict) or any(not isinstance(group.get(key), str) or not re.fullmatch(r"[0-9a-fA-F]{32}", group[key]) for key in ("key", "opc"))
        for group in groups
    ):
        raise ValueError("Credential Secret must contain four key/opc groups, each 32 hex digits")
    return groups


def subscriber(index: int, groups: list[dict]):
    if not 0 <= index < 1000:
        raise ValueError("Subscriber index out of range")
    credential = groups[index // 250]
    ambr = f"{SESSION_AMBR_MBPS} Mbps"
    snssais = [{"sst": value["sst"], "sd": value["sd"]} for value in SLICES.values()]
    dnn = {"sscModes": {"defaultSscMode": "SSC_MODE_1", "allowedSscModes": ["SSC_MODE_1"]},
           "pduSessionTypes": {"defaultSessionType": "IPV4", "allowedSessionTypes": ["IPV4"]},
           "sessionAmbr": {"uplink": ambr, "downlink": ambr},
           "5gQosProfile": {"5qi": 9, "arp": {"priorityLevel": 8, "preemptCap": "NOT_PREEMPT", "preemptVuln": "NOT_PREEMPTABLE"}}}
    return {"plmnID": "20893", "ueId": f"imsi-{BASE_IMSI + index}",
            "AuthenticationSubscription": {"authenticationManagementField": "8000", "authenticationMethod": "5G_AKA",
                "opc": {"opcValue": credential["opc"]}, "permanentKey": {"permanentKeyValue": credential["key"]}, "sequenceNumber": "000000000000"},
            "AccessAndMobilitySubscriptionData": {"gpsis": [f"msisdn-8869{index:08d}"],
                "nssai": {"defaultSingleNssais": [snssais[0]], "singleNssais": snssais},
                "subscribedUeAmbr": {"uplink": ambr, "downlink": ambr}},
            "SessionManagementSubscriptionData": [{"singleNssai": snssai, "dnnConfigurations": {"internet": deepcopy(dnn)}} for snssai in snssais],
            "SmfSelectionSubscriptionData": {"subscribedSnssaiInfos": {f"{snssai['sst']:02d}{snssai['sd']}": {"dnnInfos": [{"dnn": "internet"}]} for snssai in snssais}},
            "AmPolicyData": {"subscCats": ["5GCityVerse-onprem"]},
            "SmPolicyData": {"smPolicySnssaiData": {f"{snssai['sst']:02d}{snssai['sd']}": {"snssai": snssai, "smPolicyDnnData": {"internet": {"dnn": "internet"}}} for snssai in snssais}}}


class WebConsole:
    def __init__(self, url, token="", opener=urlopen):
        parsed = urlsplit(url or "")
        if parsed.scheme not in {"http", "https"} or not parsed.netloc or parsed.username or parsed.password:
            raise ValueError("Explicit on-prem WebConsole URL is required, without embedded credentials")
        self.url, self.token = url.rstrip("/"), token
        self.opener = opener

    @classmethod
    def from_env(cls, *, url=None):
        client = cls(url or os.environ.get("CITYVERSE_ONPREM_WEBCONSOLE_URL"), os.environ.get("CITYVERSE_ONPREM_WEBCONSOLE_TOKEN", ""))
        if not client.token:
            auth_file = os.environ.get("CITYVERSE_ONPREM_WEBCONSOLE_CREDENTIALS_FILE")
            auth = json.loads(Path(auth_file).read_text(encoding="utf-8")) if auth_file else {
                "username": os.environ.get("CITYVERSE_ONPREM_WEBCONSOLE_USERNAME"),
                "password": os.environ.get("CITYVERSE_ONPREM_WEBCONSOLE_PASSWORD")}
            client.login(auth.get("username"), auth.get("password"))
        return client

    def login(self, username, password):
        if not isinstance(username, str) or not username or not isinstance(password, str) or not password:
            raise ValueError("WebConsole login credentials are not configured")
        code, body = self.request("POST", "/api/login", {"username": username, "password": password})
        if code != 200 or not isinstance(body, dict) or not isinstance(body.get("access_token"), str) or not body["access_token"]:
            raise RuntimeError("WebConsole login failed")
        self.token = body["access_token"]

    def request(self, method, path, body=None):
        request = Request(self.url + path, data=json.dumps(body).encode() if body is not None else None,
                          method=method, headers={"Token": self.token, "Content-Type": "application/json"})
        try:
            # The full 1000-subscriber list took about 9 seconds on the real
            # lab and crossed the former 10-second bound intermittently.
            # Only this read gets extra time; writes are never auto-retried.
            timeout = 30 if method == "GET" and path == "/api/subscriber" else 10
            with self.opener(request, timeout=timeout) as response:
                raw = response.read()
                return response.status, json.loads(raw) if raw else {}
        except HTTPError as exc:
            return exc.code, {}  # Do not return/log subscriber credentials.
        except Exception:
            raise RuntimeError("On-prem WebConsole request failed") from None


def roster_indices(mapping):
    """Subscriber pool indices of exactly the commissioned roster (identity mapping).

    The roster is the ``cityverse identity mapping`` document used by
    ``compile_commission``. Each SUPI must be representable by the
    credential adapter: index = SUPI - BASE_IMSI in [0, 1000) and
    credentialGroup = index // 250.
    """
    if (type(mapping) is not dict or type(mapping.get("entries")) is not list or not mapping["entries"]):
        raise ValueError("Roster requires a nonempty identity mapping entries list")
    indices = []
    for row in mapping["entries"]:
        supi = row.get("supi") if type(row) is dict else None
        if type(supi) is not str or not re.fullmatch(r"imsi-[0-9]{15}", supi):
            raise ValueError("Roster entry requires an imsi-<15 digits> SUPI")
        index = int(supi[5:]) - BASE_IMSI
        if not 0 <= index < 1000 or row.get("credentialGroup") != index // 250:
            raise ValueError("Roster SUPI is outside the credential adapter pool")
        indices.append(index)
    if len(set(indices)) != len(indices):
        raise ValueError("Roster contains duplicate SUPIs")
    return tuple(sorted(indices))


def provision(client, groups, *, subscriber_index=None, indices=None):
    """Provision exactly ``indices`` (from roster_indices) or one ``subscriber_index``."""
    if subscriber_index is not None and (type(subscriber_index) is not int or not 0 <= subscriber_index < 1000):
        raise ValueError("Subscriber index out of range")
    if (subscriber_index is None) == (indices is None):
        raise ValueError("Provision requires exactly one of a roster (indices) or subscriber_index")
    if indices is not None:
        indices = tuple(indices)
        if (not indices or len(set(indices)) != len(indices)
                or any(type(i) is not int or not 0 <= i < 1000 for i in indices)):
            raise ValueError("Roster subscriber indices invalid")
    else:
        indices = (subscriber_index,)
    if not isinstance(groups, list) or len(groups) != 4 or any(
        not isinstance(group, dict) or any(not isinstance(group.get(key), str) or not re.fullmatch(r"[0-9a-fA-F]{32}", group[key]) for key in ("key", "opc"))
        for group in groups
    ):
        raise ValueError("Invalid credential groups")
    # GetSubscriberByID returns HTTP200 zero-value SubsData for an absent UE.
    # GetSubscribers is the authoritative WebConsole existence/uniqueness list.
    code, listed = client.request("GET", "/api/subscriber")
    if code != 200 or not isinstance(listed, list) or any(not isinstance(item, dict) for item in listed):
        raise RuntimeError("Subscriber list API is unavailable or malformed")
    existing = {item['ueId'] for item in listed}
    changed = 0
    for index in indices:
        supi = f'imsi-{BASE_IMSI + index}'
        if supi in existing:
            continue
        status, _ = client.request('POST', f'/api/subscriber/{supi}/20893/1', subscriber(index, groups))
        if not 200 <= status < 300:
            raise RuntimeError(f'Subscriber {supi} create returned HTTP {status}')
        changed += 1
    return {'requested': len(indices), 'changed': changed, 'existing': len(indices) - changed}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--credentials-file", type=Path)
    selection = parser.add_mutually_exclusive_group(required=True)
    selection.add_argument("--identity-mapping", type=Path,
                           help="Commission identity mapping (roster); provisions exactly its SUPIs")
    selection.add_argument("--subscriber-index", type=int, help="Provision only this zero-based installation pool index")
    selection.add_argument("--commissioned-environment", type=Path,
        help="Provision the exact roster through the WebConsole Service for this environment")
    parser.add_argument("--apply", action="store_true", help="Explicitly provision the roster subscribers")
    args = parser.parse_args()
    if not args.apply:
        parser.error("--apply is required for subscriber database writes")
    if bool(args.commissioned_environment) == bool(args.credentials_file):
        parser.error("use --credentials-file for an explicit roster/index, or --commissioned-environment")
    try:
        if args.commissioned_environment:
            from backend.onprem.operations.provisioning.commissioned_subscribers import resolve
            url, groups, indices = resolve(args.commissioned_environment, os.environ["KUBECONFIG"])
        else:
            url = None
            groups = credentials(args.credentials_file)
            indices = (roster_indices(json.loads(args.identity_mapping.read_text(encoding="utf-8")))
                       if args.identity_mapping else None)
    except (OSError, ValueError) as error:
        raise SystemExit(f"Roster rejected: {error}") from None
    try:
        result = provision(WebConsole.from_env(url=url), groups,
                           subscriber_index=args.subscriber_index, indices=indices)
    except RuntimeError as error:
        raise SystemExit(str(error)) from None
    print(json.dumps(result))


if __name__ == "__main__":
    main()
