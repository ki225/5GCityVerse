"""Offline-ready, capability-bounded bridge for official on-prem round policy.

Not wired to the server. Providers are trusted internal live collectors, never
JSON supplied by an HTTP client. Missing PFCP/classifier/trace providers block
installation/effect claims. NONE execution does not use this bridge.
"""
from copy import deepcopy
import hashlib
import json
import math
from pathlib import Path
import sqlite3
import time

from backend.onprem.policy.ai_policy import InvalidPolicyDecision, lease_identity, snapshot_identity, validate_decision
from backend.onprem.policy.policy import PolicyBlocked
from backend.onprem.runtime.ue import seconds as iso_seconds


PROFILE_ID = "audio-1mbps-embb-v1"
PROFILE = {"mediaType": "AUDIO", "uplinkMbps": 1, "downlinkMbps": 1,
           "receiverIp": "172.22.61.20", "receiverPort": 5201}
COMMISSION_SCOPE = {"profileId": PROFILE_ID, "operation": "create_application_policy",
                    "totalUes": 2, "slice": "embb", "maxPolicies": 1,
                    "moduleVersion": "0.10.1", "effectAndRollback": True}
IDENTITY = ("roundId", "generation", "policyRevision", "sequence")
TERMINAL = {"released", "rejected", "guard_rejected"}
ACTIVE = {"intent", "create_inflight", "outcome_unknown", "accepted", "installed", "effect_verified",
          "delete_inflight", "delete_accepted", "delete_unknown", "termination_correlated"}


def seconds(value):
    # Internal collector windows use epoch seconds; public round snapshots use ISO.
    if type(value) in (int, float) and math.isfinite(value):
        return float(value)
    return iso_seconds(value)


def fresh(at, now):
    try:
        return type(at) is not bool and -1 <= now - seconds(at) <= 15
    except (TypeError, ValueError):
        return False


def require_fresh(at, now):
    if not fresh(at, now):
        raise PolicyBlocked("Fresh native/receiver source required")


class RegisteredPolicyScope:
    """Read ALL actions from every configured journal before each mutation."""
    def __init__(self, inventory, journal):
        self.inventory, self.journal = Path(inventory), Path(journal).resolve()

    def check(self, round_id, owned_ids=()):
        try:
            value = json.loads(self.inventory.read_text())
            paths = value["journals"]
            if value.get("version") != 1 or not paths or not all(Path(p).is_absolute() for p in paths):
                return False
            resolved = [Path(p).resolve() for p in paths]
            if len(set(resolved)) != len(resolved) or self.journal not in resolved:
                return False
            for path in resolved:
                with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) as db:
                    for action_id, body in db.execute("SELECT id,record FROM policy_actions"):
                        record = json.loads(body)
                        if record.get("id") != action_id or not isinstance(record.get("state"), str):
                            return False
                        if record["state"] in TERMINAL:
                            continue
                        if record["state"] not in ACTIVE:
                            return False
                        if path != self.journal or action_id not in owned_ids or record.get("roundId") != round_id:
                            return False
            return True
        except (OSError, ValueError, KeyError, TypeError, sqlite3.Error):
            return False


def rules(upf):
    result = {}
    for name in ("pdrs", "qers"):
        rows = upf.get(name)
        if not isinstance(rows, list):
            raise PolicyBlocked("Native raw PDR/QER inventory missing")
        keyed = {}
        for row in rows:
            if type(row.get("id")) is not int or type(row.get("seid")) is not int:
                raise PolicyBlocked("Native rule identifiers must be integers")
            key = (row["seid"], row["id"])
            if key in keyed:
                raise PolicyBlocked("Duplicate native rule identity")
            keyed[key] = {k: deepcopy(v) for k, v in row.items() if k != "observedAt"}
        result[name] = keyed
    return result


def owned_policy_join(record, current, receipt, now):
    """Permit only the exact accepted PFCP delta for this owned N5 request.

    Every baseline rule (including the control UE) must remain unchanged. Other
    new PDRs/QERs or unrelated residuals stay quarantined, even on the same UE.
    """
    baseline = record["baseline"]["native"]
    old_upf, upf = baseline["upf"], current["upf"]
    if (current["binding"] != record["binding"] or upf.get("available") is not True
            or current.get("sessionId") != baseline.get("sessionId")
            or current.get("upfName") != baseline.get("upfName")):
        raise PolicyBlocked("Native policy binding/source mismatch")
    require_fresh(upf.get("observedAt"), now)
    require_fresh(receipt.get("observedAt"), now)
    if any(upf.get(k) != old_upf.get(k) for k in ("epoch", "netns", "interfaceIndex", "moduleVersion")):
        raise PolicyBlocked("Native UPF epoch or module changed")
    if (receipt.get("actionId") != record["id"] or receipt.get("appSessionUri") != record["uri"]
            or receipt.get("pcfContext", {}).get("ascReqData") != record["request"]["ascReqData"]):
        raise PolicyBlocked("Official app-session readback does not identify the owned request")
    pfcp = receipt.get("pfcp", {})
    if (type(pfcp.get("sequence")) is not int or pfcp.get("responseSequence") != pfcp["sequence"]
            or type(pfcp.get("cause")) is not int or pfcp["cause"] != 1
            or pfcp.get("operation") != "SESSION_MODIFICATION"
            or not record["createdAt"] <= seconds(pfcp.get("requestAt")) < seconds(pfcp.get("responseAt")) <= now + 1):
        raise PolicyBlocked("Accepted post-intent PFCP transaction missing")
    expected_classifier = {"ueIp": record["binding"]["ip"], "receiverIp": PROFILE["receiverIp"],
                           "receiverPort": PROFILE["receiverPort"], "protocol": "UDP"}
    if pfcp.get("classifier") != expected_classifier:
        raise PolicyBlocked("PFCP flow classifier does not match the tested flow")
    before, after = rules(old_upf), rules(upf)
    baseline_pdrs = [r for r in before["pdrs"].values() if r.get("ip") == record["binding"]["ip"]]
    seids = {r["seid"] for r in baseline_pdrs}
    if len(seids) != 1 or len(baseline_pdrs) != 2:
        raise PolicyBlocked("Baseline PDU does not have one native UL/DL pair")
    seid = next(iter(seids))
    if pfcp.get("seid") != str(seid):
        raise PolicyBlocked("PFCP SEID does not match the bound baseline PDU")
    for key in ("newPdrIds", "newQerIds"):
        values = pfcp.get(key)
        if not isinstance(values, list) or any(type(i) is not int for i in values) or len(set(values)) != len(values):
            raise PolicyBlocked("PFCP new rule inventory malformed")
    pdr_keys = {(seid, i) for i in pfcp["newPdrIds"]}
    qer_keys = {(seid, i) for i in pfcp["newQerIds"]}
    if len(pdr_keys) != 2 or len(qer_keys) != 1:
        raise PolicyBlocked("Only the live-verified new PDR pair and one QER are supported")
    for name, allowed in (("pdrs", pdr_keys), ("qers", qer_keys)):
        if any(after[name].get(k) != v for k, v in before[name].items()) or set(after[name]) != set(before[name]) | allowed or set(before[name]) & allowed:
            raise PolicyBlocked("Baseline changed or nonowned extra native rule detected")
    pdrs = [after["pdrs"][key] for key in pdr_keys]
    qer = after["qers"][next(iter(qer_keys))]
    if (any(p.get("ip") != record["binding"]["ip"] or p.get("qerIds") != [qer["id"]] for p in pdrs)
            or sum(p.get("ulTeid") is not None for p in pdrs) != 1
            or qer.get("mbrKbps") != {"ul": 1024, "dl": 1024}
            or qer.get("gbrKbps") != {"ul": 1024, "dl": 1024}
            or type(qer.get("qfi")) is not int or not 1 <= qer["qfi"] <= 63
            or type(qer.get("gate")) is not int or qer["gate"] != 0
            or set(qer.get("pdrIds", [])) != {key[1] for key in pdr_keys}):
        raise PolicyBlocked("Installed policy rule fields differ from the verified profile")
    allowed_residual = {"pfcpSeid": str(seid), "ip": record["binding"]["ip"], "reason": "incomplete_or_ambiguous_pdr_pair"}
    if any(row != allowed_residual for row in upf.get("residuals", [])):
        raise PolicyBlocked("Nonowned native residual remains quarantined")
    return {"observedAt": upf["observedAt"], "pfcpSeid": str(seid), "pdrIds": sorted(pfcp["newPdrIds"]),
            "qerIds": sorted(pfcp["newQerIds"]), "qfi": qer["qfi"], "pfcpSequence": pfcp["sequence"],
            "upfEpoch": upf["epoch"], "installedAt": seconds(pfcp["responseAt"]), "source": "official-app-context-pfcp-native-rules"}


def receiver_rates(windows, binding, port, now, receiver_pod_uid):
    if not isinstance(receiver_pod_uid, str) or not receiver_pod_uid:
        raise PolicyBlocked("Pinned N6 receiver Pod UID required")
    if not isinstance(windows, list) or len(windows) != 2 or {w.get("direction") for w in windows} != {"ul", "dl"}:
        raise PolicyBlocked("Both complete identified receiver windows required")
    rates = {}
    for row in windows:
        if (row.get("source") != "native-iperf3-receiver" or row.get("binding") != binding
                or row.get("receiverPodUid") != receiver_pod_uid
                or row.get("endpoint") != PROFILE["receiverIp"] or row.get("port") != port
                or row.get("durationSeconds") != 10 or row.get("offeredTargetMbps") != 4):
            raise PolicyBlocked("Receiver does not match the verified traffic profile")
        require_fresh(row.get("finishedAt"), now)
        for field in ("startedAt", "finishedAt", "receivedMbps", "offeredObservedMbps", "packets", "lostPackets"):
            value = row.get(field)
            if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
                raise PolicyBlocked("Receiver metrics invalid")
        if (not 8 <= row["finishedAt"] - row["startedAt"] <= 40 or row["packets"] < 100
                or row["lostPackets"] > row["packets"] or not 3.5 <= row["offeredObservedMbps"] <= 4.5):
            raise PolicyBlocked("Receiver window is incomplete or offered load changed")
        rates[row["direction"]] = row["receivedMbps"]
    return rates


class RoundPolicyBridge:
    """Synchronous bounded operations; caller can offload to its serialized worker.

    resources must implement native, baseline, policy_receipt, effect_windows,
    restoration, callback, and native_release using actual scoped collectors.
    No production provider is supplied here; enabled defaults false.
    """
    def __init__(self, adapter, inventory, resources, snapshot_reader, *, enabled=False, clock=time.time,
                 commissioning_verifier=None):
        self.adapter, self.resources, self.snapshot_reader = adapter, resources, snapshot_reader
        self.scope = RegisteredPolicyScope(inventory, adapter.journal.path)
        self.enabled, self.clock = enabled, clock
        # Trusted startup dependency, NOT an HTTP receipt or a self-signed proof.
        # It must independently resolve an accepted durable commissioning record,
        # check authenticity/revocation and current runtime identity compatibility.
        # No production verifier is supplied by this offline bridge.
        self.commissioning_verifier = commissioning_verifier

    def _commissioned(self, snapshot):
        if not callable(self.commissioning_verifier):
            return False
        try:
            proof = self.commissioning_verifier(deepcopy(COMMISSION_SCOPE), deepcopy(snapshot))
            if (not isinstance(proof, dict)
                    or proof.get("schemaVersion") != "cityverse.policy-commissioning/v1"
                    or not isinstance(proof.get("scope"), dict)
                    or proof["scope"] != COMMISSION_SCOPE
                    or any(type(proof["scope"][key]) is not type(value) for key, value in COMMISSION_SCOPE.items())
                    or proof.get("status") != "independently_accepted"
                    or not isinstance(proof.get("proofId"), str) or not proof["proofId"].strip()
                    or len(proof["proofId"]) > 256):
                return False
            now = self.clock()
            accepted, expires = proof.get("acceptedAt"), proof.get("expiresAt")
            return (type(accepted) in (int, float) and type(expires) in (int, float)
                    and math.isfinite(accepted) and math.isfinite(expires)
                    and accepted <= now < expires)
        except Exception:
            # Missing/unknown proof, verifier outage or invalid runtime binding
            # cannot become a verified candidate. Cleanup remains independent.
            return False

    def records(self, round_id):
        with self.adapter.journal.connect() as db:
            return [json.loads(row[0]) for row in db.execute("SELECT record FROM policy_actions")
                    if json.loads(row[0]).get("roundId") == round_id]

    def candidates(self, snapshot):
        rows = snapshot.get("perUe", [])
        if (not self.enabled or snapshot.get("allocation", {}).get("total") != 2 or len(rows) != 2
                or len({row.get("supi") for row in rows}) != 2 or any(row.get("slice") != "embb" for row in rows)
                or not self._commissioned(snapshot)):
            return []
        return [{"id": PROFILE_ID + ":" + row["supi"], "operation": "create_application_policy",
                 "profileId": PROFILE_ID, "supi": row["supi"], "verified": True} for row in rows]

    def static_proposal(self, snapshot, target_supi):
        candidate = next((c for c in self.candidates(snapshot) if c["supi"] == target_supi), None)
        if candidate is None:
            raise PolicyBlocked("No verified fixed-profile candidate for this allocation")
        return {"snapshot": snapshot_identity({**snapshot, "capabilities": {**snapshot.get("capabilities", {}),
                                                                             "aiPolicy": True}}, self.clock()),
                "candidateIds": [candidate["id"]],
                "rationale": "Fixed verified AUDIO 1 Mbps profile; one unchanged control UE"}

    def _snapshot_guard(self, expected):
        actual = self.snapshot_reader()
        if any(actual.get(k) != expected.get(k) for k in IDENTITY):
            raise PolicyBlocked("Policy decision snapshot was superseded")
        try:
            expected_lease = lease_identity(expected)
            actual_lease = lease_identity(actual)
        except InvalidPolicyDecision as exc:
            raise PolicyBlocked("Policy fleet lease identity is invalid") from exc
        if actual_lease != expected_lease:
            raise PolicyBlocked("Policy fleet lease cohort was superseded")
        require_fresh(actual.get("observedAt"), self.clock())
        require_fresh(expected.get("observedAt"), self.clock())

    def apply(self, snapshot, proposal, *, strategy, model_result=None):
        self._snapshot_guard(snapshot)
        allowed = self.candidates(snapshot)
        if strategy not in {"static", "ai"} or not allowed:
            raise PolicyBlocked("Only the verified two-UE eMBB fixed profile is enabled")
        if strategy == "ai" and (not isinstance(model_result, dict) or model_result.get("provider") != "openai"
                or model_result.get("status") != "proposed" or model_result.get("applied") is not False
                or not model_result.get("responseId") or model_result.get("decision") != proposal):
            raise PolicyBlocked("A real structured OpenAI proposal is required; no fallback")
        validated_snapshot = {**snapshot, "capabilities": {**snapshot.get("capabilities", {}), "aiPolicy": True}}
        validate_decision(proposal, validated_snapshot, allowed, now=self.clock())
        if len(proposal["candidateIds"]) > 1:
            raise PolicyBlocked("Only one policy plus one unchanged control has been verified")
        if not proposal["candidateIds"]:
            return []  # Explicit valid AI no-op, no policy mutation.
        selected = next(c for c in allowed if c["id"] == proposal["candidateIds"][0])
        action_id = "round-policy-" + hashlib.sha256((snapshot["roundId"] + ":" + str(snapshot["policyRevision"]) + ":" + selected["supi"]).encode()).hexdigest()[:32]
        existing = self.records(snapshot["roundId"])
        if existing:
            if (len(existing) == 1 and existing[0]["id"] == action_id
                    and existing[0]["baseline"].get("proposal") == proposal
                    and existing[0]["baseline"].get("strategy") == strategy):
                return [self.view(action_id)]  # Durable duplicate, never POST again.
            raise PolicyBlocked("Replacement or repeated policies in a round are not verified")
        if not self.scope.check(snapshot["roundId"]):
            raise PolicyBlocked("Journal is unregistered or another policy still owns resources")
        baseline = self.resources.baseline(snapshot, selected["supi"])
        native, control = baseline["native"], baseline["controlBinding"]
        binding = native["binding"]
        target = next(r for r in snapshot["perUe"] if r["supi"] == selected["supi"])
        control_row = next(r for r in snapshot["perUe"] if r["supi"] != selected["supi"])
        for row, identity in ((target, binding), (control_row, control)):
            if (identity.get("generation") != snapshot["generation"] or any(row.get(k) != identity.get(v) for k, v in
                    (("supi", "supi"), ("ueIp", "ip"), ("podUid", "podUid"), ("tun", "tun")))):
                raise PolicyBlocked("Policy/control native identities do not match the round")
        if (not isinstance(target.get("sessionId"), str) or not target["sessionId"].isdigit()
                or not isinstance(control_row.get("sessionId"), str) or not control_row["sessionId"].isdigit()
                or target.get("sessionId") != native.get("sessionId") or target.get("upf") != native.get("upfName")
                or control_row.get("sessionId") != baseline.get("controlSessionId")
                or control_row.get("upf") != baseline.get("controlUpfName")
                or target.get("upf") != "upf-embb" or control_row.get("upf") != "upf-embb"):
            raise PolicyBlocked("Native session/UPF identities do not match the round")
        if (binding.get("sst") != 1 or binding.get("sd") != "000001" or binding.get("dnn") != "internet"
                or native.get("qosReadback") != "QoS Enable: 1" or native["upf"].get("moduleVersion") != "0.10.1"
                or any(native.get("ueAmbrMbps", {}).get(d, 0) <= 4 for d in ("ul", "dl"))):
            raise PolicyBlocked("Verified native QoS/module/UE-AMBR preconditions missing")
        require_fresh(native["upf"].get("observedAt"), self.clock())
        if native["upf"].get("residuals"):
            raise PolicyBlocked("Baseline has native residuals")
        for role, identity, port in (("target", binding, 5201), ("control", control, 5202)):
            if any(rate < 3 for rate in receiver_rates(baseline[role], identity, port, self.clock(), baseline.get("receiverPodUid")).values()):
                raise PolicyBlocked("Actual baseline does not meet the predeclared offered-load test")
        baseline = {**baseline, "strategy": strategy, "proposal": deepcopy(proposal), "sourceSnapshot": {k: snapshot[k] for k in IDENTITY},
                    "targetPolicyRevision": snapshot["policyRevision"] + 1, "profileId": PROFILE_ID}
        def guard(record):
            self._snapshot_guard(snapshot)
            if not self._commissioned(snapshot):
                return False
            if not self.scope.check(snapshot["roundId"], {action_id}):
                return False
            observed = self.resources.native(binding)
            require_fresh(observed["upf"].get("observedAt"), self.clock())
            return (observed["binding"] == binding and rules(observed["upf"]) == rules(native["upf"])
                    and observed.get("sessionId") == native.get("sessionId")
                    and observed.get("upfName") == native.get("upfName")
                    and observed.get("qosReadback") == "QoS Enable: 1"
                    and observed.get("ueAmbrMbps") == native.get("ueAmbrMbps")
                    and all(observed["upf"].get(k) == native["upf"].get(k)
                            for k in ("epoch", "netns", "interfaceIndex", "moduleVersion")))
        request_snapshot = {"generation": snapshot["generation"], "sequence": snapshot["sequence"],
                            "policyRevision": snapshot["policyRevision"], "observedAt": snapshot["observedAt"], "totalUes": 2}
        self.adapter.create(action_id, snapshot["roundId"], binding, PROFILE, baseline, request_snapshot, guard)
        return [self.view(action_id)]

    def view(self, action_id):
        record = self.adapter.journal.get(action_id)
        installation = record.get("installationEvidence")
        effect = record.get("effectEvidence")
        now = self.clock()
        installed = bool(record["state"] in {"installed", "effect_verified"} and installation and fresh(installation.get("observedAt"), now))
        return {"id": action_id, "kind": "application_policy", "operation": "create_application_policy",
                "roundId": record["roundId"], "generation": record["binding"]["generation"],
                "policyRevision": record["baseline"]["targetPolicyRevision"], "sourcePolicyRevision": record["snapshot"]["policyRevision"],
                "sourceSequence": record["snapshot"]["sequence"],
                "supi": record["binding"]["supi"], "profileId": PROFILE_ID,
                "strategy": record["baseline"].get("strategy"), "requested": True,
                "accepted": record.get("httpStatus") == 201 or bool(record.get("acceptedAt")),
                "installed": installed,
                "effectVerified": bool(installed and record["state"] == "effect_verified" and effect and fresh(effect.get("observedAt"), now)),
                "cleanupState": record["state"], "resourceUri": record.get("uri")}

    def observe_installation(self, action_id):
        record = self.adapter.journal.get(action_id)
        if record["state"] not in {"accepted", "installed", "effect_verified"} or not self.scope.check(record["roundId"], {action_id}):
            raise PolicyBlocked("No exclusively owned accepted policy to observe")
        evidence = owned_policy_join(record, self.resources.native(record["binding"]), self.resources.policy_receipt(record), self.clock())
        self.adapter.journal.transition(action_id, {record["state"]}, "installed", installationEvidence=evidence, effectEvidence=None,
                                        acceptedAt=record.get("acceptedAt", record["createdAt"]))
        return self.view(action_id)

    def verify_effect(self, action_id):
        # Re-observe installation first; HTTP acceptance or a supplied success
        # boolean can never substitute for an actual native rule join.
        self.observe_installation(action_id)
        record = self.adapter.journal.get(action_id)
        windows = self.resources.effect_windows(record)
        expected = {"roundId": record["roundId"], "generation": record["binding"]["generation"],
                    "policyRevision": record["baseline"]["targetPolicyRevision"]}
        if any(windows.get(k) != v for k, v in expected.items()):
            raise PolicyBlocked("Effect belongs to a different round or policy revision")
        now = self.clock()
        rates = {}
        for role, binding, port in (("target", record["binding"], 5201),
                                    ("control", record["baseline"]["controlBinding"], 5202)):
            rates[role] = receiver_rates(windows[role], binding, port, now, record["baseline"].get("receiverPodUid"))
            for window in windows[role]:
                if window["startedAt"] < record["installationEvidence"]["installedAt"]:
                    raise PolicyBlocked("Traffic predates installation observation")
        if any(not .6 <= rate <= 1.25 for rate in rates["target"].values()):
            raise PolicyBlocked("Measured target rate fails the fixed cap tolerance")
        baseline_control = {w["direction"]: w["receivedMbps"] for w in record["baseline"]["control"]}
        if any(rates["control"][d] < .8 * baseline_control[d] for d in ("ul", "dl")):
            raise PolicyBlocked("Unchanged control lost throughput")
        trace = windows.get("trace", {})
        require_fresh(trace.get("finishedAt"), now)
        if (trace.get("source") != "native-pcap-decoded" or type(trace.get("kernelDrops")) is not int
                or trace.get("receiverPodUid") != record["baseline"].get("receiverPodUid")
                or trace["kernelDrops"] != 0 or trace.get("upfEpoch") != record["installationEvidence"]["upfEpoch"]
                or trace.get("pfcpSequence") != record["installationEvidence"]["pfcpSequence"]):
            raise PolicyBlocked("Independent native packet capture identity/completeness missing")
        packets = trace.get("packets")
        if not isinstance(packets, list):
            raise PolicyBlocked("Decoded native packet observations missing")
        counters = {}
        for role, binding, port in (("target", record["binding"], 5201),
                                    ("control", record["baseline"]["controlBinding"], 5202)):
            for window in windows[role]:
                start, end, direction = window["startedAt"], window["finishedAt"], window["direction"]
                if not type(trace.get("startedAt")) in (int, float) or not trace["startedAt"] <= start < end <= trace["finishedAt"]:
                    raise PolicyBlocked("Capture does not cover every receiver window")
                counts = {"n3": 0, "n6": 0}
                for packet in packets:
                    if (packet.get("direction") != direction or packet.get("receiverIp") != PROFILE["receiverIp"]
                            or packet.get("receiverPort") != port):
                        continue
                    stamp = packet.get("timestamp")
                    if type(stamp) not in (int, float) or not math.isfinite(stamp):
                        raise PolicyBlocked("Malformed packet timestamp")
                    if not start <= stamp <= end:
                        continue
                    interface = packet.get("interface")
                    if interface not in counts or packet.get("protocol") != "UDP":
                        raise PolicyBlocked("Packet interface/protocol mismatch")
                    if interface == "n3" and packet.get("ueIp") != binding["ip"]:
                        raise PolicyBlocked("Packet UE identity mismatch")
                    counts[interface] += 1
                ingress, egress = (counts["n3"], counts["n6"]) if direction == "ul" else (counts["n6"], counts["n3"])
                if ingress < 100 or egress < 1 or (role == "target" and egress >= .5 * ingress) or (role == "control" and egress < .9 * ingress):
                    raise PolicyBlocked("Native ingress/egress does not confirm isolated policing")
                counters[role + ":" + direction] = counts
        observed_at = min(w["finishedAt"] for role in ("target", "control") for w in windows[role])
        # Collection can be slow or cross a UPF/policy epoch. Re-read both
        # sources after collection; a fresh receiver cannot refresh old rules.
        if not self.scope.check(record["roundId"], {action_id}):
            raise PolicyBlocked("Policy ownership changed during effect collection")
        final_native = self.resources.native(record["binding"])
        final_receipt = self.resources.policy_receipt(record)
        final_time = self.clock()
        final_installation = owned_policy_join(record, final_native, final_receipt, final_time)
        if ({k: v for k, v in final_installation.items() if k != "observedAt"}
                != {k: v for k, v in record["installationEvidence"].items() if k != "observedAt"}):
            raise PolicyBlocked("Policy identity changed during effect collection")
        for role, binding, port in (("target", record["binding"], 5201), ("control", record["baseline"]["controlBinding"], 5202)):
            receiver_rates(windows[role], binding, port, final_time, record["baseline"].get("receiverPodUid"))
        require_fresh(trace.get("finishedAt"), final_time)
        self.adapter.journal.transition(action_id, {"installed"}, "effect_verified",
            installationEvidence=final_installation,
            effectEvidence={**expected, "observedAt": observed_at, "source": "receiver-and-native-packet-capture",
                            "ratesMbps": rates, "packetCounts": counters})
        return self.view(action_id)

    def delete_owned(self, round_id):
        results = []
        for record in self.records(round_id):
            state = record["state"]
            if state in {"accepted", "installed", "effect_verified"}:
                self.adapter.delete(record["id"], lambda r: self.scope.check(round_id, {r["id"]}) and self.resources.owns(r) is True)
            current = self.adapter.journal.get(record["id"])
            if current["state"] == "delete_inflight":
                self.adapter.journal.transition(record["id"], {"delete_inflight"}, "delete_unknown",
                    reason="Restart encountered an uncertain delete; never retry POST")
                current = self.adapter.journal.get(record["id"])
            results.append({**self.view(record["id"]), "requiresPduTermination": current["state"] in {"outcome_unknown", "create_inflight", "termination_correlated", "delete_unknown"}})
        return results

    def reconcile_cleanup(self, round_id):
        for record in self.records(round_id):
            if record["state"] in TERMINAL:
                continue
            if not self.scope.check(round_id, {record["id"]}):
                raise PolicyBlocked("Unrelated or unregistered policy blocks cleanup proof")
            if record["state"] in {"outcome_unknown", "create_inflight", "termination_correlated"}:
                self.adapter.reconcile_termination(record["id"], self.resources.callback, self.resources.native_release)
            elif record["state"] in {"delete_accepted", "delete_unknown", "delete_inflight"}:
                self.adapter.verify_deleted(record["id"], self.resources.restoration)
            else:
                raise PolicyBlocked("Owned policy deletion has not been requested")
        return [self.view(r["id"]) for r in self.records(round_id)]
