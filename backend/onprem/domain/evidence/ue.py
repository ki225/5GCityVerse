"""Pure UE observation, stability and owned release interpretation."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceConflict, EvidenceError, EvidenceIntegrityFault, EvidenceUnavailable
from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS, EVIDENCE_WINDOW, FUTURE_SKEW_SECONDS, UE_UPF_FUTURE_SKEW_SECONDS, is_fresh
from backend.onprem.domain.intents.device_contracts import digest
from collections import Counter
from copy import deepcopy
from dataclasses import dataclass
from dataclasses import field
from typing import Any
import ipaddress
import json
import math
import time
import weakref


def verified_device_state(generation, evidence, *, now, maximum_age):
    from backend.onprem.core.errors import ContractError
    from backend.onprem.domain.intents.device_contracts import DeviceAllocation
    from backend.onprem.core.errors import EvidenceUnavailable
    from backend.onprem.core.time_codec import seconds
    from backend.onprem.domain.evidence.sessions import session_rows
    expected = {d.device_id: d for d in (DeviceAllocation.from_dict(r['device']) for r in generation['allocation'])}
    reserved={r['device']['device_id']:{s['session_id']:s['pdu_session_id'] for s in r.get('reservedSessions',[])}
              for r in generation['allocation']}
    source=evidence.get('source')
    if (source not in NATIVE_DEVICE_SOURCES or evidence.get('schemaVersion') != 'cityverse.current-state/v2'
            or type(evidence.get('populationRevision',0)) is not int):
        raise EvidenceIntegrityFault('Native device observer schema mismatch')
    if (evidence.get('generation') != generation['generation']
            or evidence.get('populationRevision',0)!=generation.get('populationRevision',0)):
        raise EvidenceUnavailable('Native device observation no longer matches current population')
    def fresh(value):
        at = seconds(value)
        if (not generation['created'] <= at <= now+1
                or source!=FREE_RAN_SOURCE and now-at > maximum_age):
            raise EvidenceUnavailable('Native device proof stale or predates generation')
    fresh(evidence.get('observedAt'))
    try:
        rows = session_rows(evidence)
    except (ContractError, ValueError, KeyError, TypeError) as exc:
        raise EvidenceIntegrityFault('Native device session coverage malformed') from exc
    devices = {d['deviceId']: d for d in evidence['devices']}
    if set(devices) != set(expected):
        raise EvidenceUnavailable('Native physical device coverage incomplete')
    epoch = []
    for device_id, device in expected.items():
        actual = devices[device_id]
        if actual.get('supi') != device.supi or any(not actual.get(k) for k in ('podUid', 'containerId', 'processEpoch')):
            raise EvidenceUnavailable('Native device incarnation missing')
        current = [r for r in rows if r['deviceId'] == device_id]
        if source==FREE_RAN_SOURCE and len(device.sessions)!=1:
            raise EvidenceIntegrityFault('FreeRAN device observer cannot attest multiple PDU sessions')
        specs = {s.session_id: s for s in device.sessions}
        if len(current) != len(specs) or {r.get('logicalSessionId') for r in current} != set(specs):
            raise EvidenceUnavailable('Native device logical session coverage incomplete')
        for row in current:
            spec, proof = specs[row['logicalSessionId']], row.get('proof', {})
            if reserved[device_id].get(spec.session_id) != row['pduSessionId']:
                raise EvidenceConflict('Native PDU differs from exact reserved admission identity')
            if (row.get('dnn'),row.get('snssai')) != (spec.dnn,spec.snssai):
                raise EvidenceConflict('Native PDU does not match commissioned device session')
            if proof.get('source') != source or any(proof.get(flag) is not True for flag in
                    ('amf_registered','smf_active','pfcp_kernel_verified','tun_present','connectivity_verified')):
                raise EvidenceUnavailable('Native device establishment proof incomplete')
            if source==FREE_RAN_SOURCE:
                attachment=proof.get('spatialRan',{})
                if (attachment.get('source')!=source or attachment.get('vendor')!='free-ran-ue'
                        or attachment.get('supi')!=device.supi or attachment.get('pdr_far_gnb_verified') is not True
                        or attachment.get('gnbPodUid')!=proof.get('gnbPodUid') or not attachment.get('gnbIncarnation')
                        or not attachment.get('amfIncarnation') or attachment.get('peer',{}).get('sctpEstablished') is not True
                        or proof.get('mm_registration_source')!='native-amf-current-registration+free-ran-gnb-api'):
                    raise EvidenceUnavailable('FreeRAN current reciprocal native attachment missing')
            fresh(proof.get('observedAt'))
            if proof.get('sessionKey') != row['sessionKey'] or not proof.get('smfBootEpoch') or proof.get('upfEpoch') != row['upfEpoch']:
                raise EvidenceUnavailable('Native device SMF or UPF incarnation mismatch')
            if any(proof.get(k) != actual[k] for k in ('podUid','containerId','processEpoch')):
                raise EvidenceConflict('Native PDU belongs to a different process')
            epoch.append((row['sessionKey'],proof['smfBootEpoch'],row['upfEpoch'],actual['podUid'],actual['containerId'],actual['processEpoch']))
    result = blank_status(generation['generation'], generation['desired'])
    # Legacy aggregate counters count physical UEs. Exact PDU totals have their
    # own fields; two PDU sessions never become two registrations.
    for field in ('allocated','registered','pduEstablished','trafficVerified'):
        result[field] = len(devices)
    devices=[dict(d,slice=expected[d['deviceId']].access_slice,registered=True,pduEstablished=True,trafficVerified=True) for d in evidence['devices']]
    rows=[dict(r,registered=True,pduEstablished=True,trafficVerified=True) for r in rows]
    result.update(schemaVersion='cityverse.current-state/v2', source=source,
        populationRevision=evidence.get('populationRevision',0),
        devices=devices,perUe=devices,perSession=rows,
        requestedSessions=sum(len(d.sessions) for d in expected.values()),
        establishedSessions=len(rows),observedAt=evidence['observedAt'],errors=[],
        evidenceSources=[source])
    for name, values in result['slices'].items():
        count = sum(d.access_slice == name for d in expected.values())
        for field in ('allocated','registered','pduEstablished','trafficVerified'):
            values[field] = count
    for name in ('sources','gnb','subscriberPool','ranHealth','spatialRan','observationFence'):
        if name in evidence:
            result[name] = evidence[name]
    return result, json.dumps(sorted(epoch),separators=(',',':'))


SOURCES = ("ue", "amf", "smf", "upf", "traffic")


COUNTERS = ("requested", "allocated", "registered", "pduEstablished", "trafficVerified", "failed")


def blank_status(generation: int = 0, counts: dict[str, int] | None = None) -> dict[str, Any]:
    from backend.onprem.core.settings import SLICES
    counts = counts or {name: 0 for name in SLICES}
    slices = {name: {**{key: 0 for key in COUNTERS}, "requested": count,
                     "allocated": count if generation else 0, "status": "requested" if generation else "not_configured"}
              for name, count in counts.items()}
    return {"generation": generation, "status": "requested" if generation else "not_configured",
            **{key: sum(item[key] for item in slices.values()) for key in COUNTERS},
            "slices": slices, "observedAt": None, "evidenceSources": [], "errors": [],
            "stableSince": None, "perUe": [], "runtime": "kubeadm",
            "credentialModel": "shared-per-immutable-250-SUPI-group"}


def ran_connected(status, now=None):
    """RAN connectivity is independent of a clean/stopped zero-UE lifecycle."""
    from backend.onprem.core.settings import SLICES
    from backend.onprem.core.time_codec import seconds
    now=time.time() if now is None else now
    health=status.get('ranHealth',{})
    trusted_slice_sources={'native-ngap-sctp/v2','commissioned-native-ngap/v1'}
    try:
        def current(row):
            return (row.get('available') is True and row.get('ngapAssociated') is True
                    and row.get('source') in trusted_slice_sources
                    and row.get('gnbIncarnation') and row.get('amfIncarnation')
                    and (row.get('peer',{}).get('sctpEstablished') is True
                        if row.get('source')=='commissioned-native-ngap/v1'
                        else row.get('peer',{}).get('ngSetupState')=='CONNECTED')
                    and (row.get('basis')=='reciprocal-n2-sctp'
                        if row.get('source')=='commissioned-native-ngap/v1'
                        else is_fresh(seconds(row.get('observedAt')), now, EVIDENCE_WINDOW)))
        def complete(row):
            if not current(row):return False
            proofs=row.get('spatialReadouts')
            if proofs is not None:
                if not isinstance(proofs,list) or not proofs or not all(current(p) for p in proofs):return False
                ids=[proof.get('gnbId') for proof in proofs]
                if not all(ids) or len(set(ids))!=len(ids):return False
                if 'commissionedGnbIds' in row and set(ids)!=set(row['commissionedGnbIds']):return False
            return True
        expected_services=set(SLICES)
        if any(row.get('source')=='commissioned-native-ngap/v1' for row in health.get('slices',{}).values()):
            from backend.onprem.core.config_files import compiled_values
            values=compiled_values()
            selected=values['bootstrap']['selectedGnbId']
            gnbs=[g for g in values['city']['gnbs'] if g['id']==selected]
            if len(gnbs)!=1:return False
            expected_services=set(gnbs[0]['serviceIds'])
        return (health.get('source')=='native-ngap-sctp/v2' and health.get('connected') is True
                and set(health.get('slices',{}))==expected_services
                and all(complete(row) for row in health['slices'].values()))
    except (ValueError,TypeError,KeyError,EvidenceError):return False


def population_revision(value):
    """Membership metadata is an exact integer, never a truthy/defaulted proof."""
    revision=value.get('populationRevision',0)
    if type(revision) is not int or revision<0:
        raise EvidenceIntegrityFault('Invalid current population revision')
    return revision


class EvidenceVerifier:
    def __init__(self, max_age: float = EVIDENCE_MAX_AGE_SECONDS, stable_seconds: float = 60, endpoints=None, services=None):
        self.max_age, self.stable_seconds = max_age, stable_seconds
        self.endpoints = dict(endpoints or {})
        self.services = deepcopy(services or {})
        self._generation = None
        self._epoch = None
        self._since: float | None = None
        self._last: float | None = None

    def reset(self):
        self._since = self._last = None

    def fresh(self, observed: Any, now: float, created: float, *, future_skew: float = FUTURE_SKEW_SECONDS):
        from backend.onprem.core.time_codec import seconds
        value = seconds(observed)
        return created <= value <= now + future_skew and now - value <= self.max_age

    def evaluate(self, generation: dict, evidence: dict, now: float | None = None):
        from backend.onprem.core.errors import EvidenceUnavailable
        from backend.onprem.core.time_codec import seconds
        from backend.onprem.core.time_codec import timestamp
        now = time.time() if now is None else now
        if any('device' in r for r in generation['allocation']):
            try:
                revision=population_revision(generation)
                if population_revision(evidence)!=revision:
                    raise EvidenceUnavailable('Native device population revision changed')
                result,epoch=verified_device_state(generation,evidence,now=now,maximum_age=self.max_age)
                result['populationRevision']=revision
                if 'ranHealth' not in result:
                    result['ranHealth']={'source':'native-ngap-sctp/v2','connected':True,
                        'slices':json.loads(json.dumps(evidence.get('gnb',{})))}
                result['ranHealth']['connected']=bool(ran_connected(result,now))
                if self._generation!=generation['generation'] or self._epoch!=epoch or self._last is None or now-self._last>self.max_age:
                    self._since=None
                self._since=now if self._since is None else self._since
                self._generation,self._epoch,self._last=generation['generation'],epoch,now
                result['stableSince']=timestamp(self._since)
                duration=max(0,min(now-self._since,seconds(result['observedAt'])-seconds(result['stableSince'])))
                result['status']='established' if duration>=self.stable_seconds else 'verifying_traffic'
            except (EvidenceError,ValueError,TypeError,KeyError,AttributeError):
                self.reset()
                result=blank_status(generation['generation'],generation['desired'])
                result.update(status='verification_unavailable',errors=['Native device establishment proof unavailable'])
            for item in result['slices'].values():
                item['status']=result['status']
            return result
        result = blank_status(generation["generation"], generation["desired"])
        # Retain original native source times/identities for UI and AI. Zero UE
        # cleanup can still be verified while transport health is unavailable.
        try:
            result['ranHealth']={'source':'native-ngap-sctp/v2','connected':True,
                                 'slices':json.loads(json.dumps(evidence.get('gnb',{})))}
            result['ranHealth']['connected']=bool(ran_connected(result,now))
            if evidence.get("generation") != generation["generation"]:
                raise EvidenceConflict("Evidence belongs to another generation")
            if not self.fresh(evidence.get("observedAt"), now, generation["created"]):
                raise EvidenceUnavailable("Evidence is stale or predates the generation")
            if result["requested"] == 0 and evidence.get("sources", {}).get("smf", {}).get("inventoryComplete") is False:
                raise EvidenceUnavailable("SMF exposes no complete context inventory; zero-session completion cannot be verified")
            for name in SOURCES:
                if name == "traffic" and result["requested"] == 0:
                    # A release-only snapshot deliberately does not run a UE
                    # traffic probe once no bearer should exist.
                    continue
                source = evidence.get("sources", {}).get(name, {})
                if source.get("available") is not True or not source.get("source") or not self.fresh(
                        source.get("observedAt"), now, generation["created"],
                        future_skew=UE_UPF_FUTURE_SKEW_SECONDS if name in {"ue", "upf", "traffic"} else FUTURE_SKEW_SECONDS):
                    raise EvidenceUnavailable(f"{name} identity evidence is unavailable or stale")
                result["evidenceSources"].append(source["source"])
            rows = evidence.get("ues")
            if not isinstance(rows, list) or any(not isinstance(row, dict) or not isinstance(row.get("supi"), str) for row in rows):
                raise EvidenceIntegrityFault("Malformed per-UE evidence")
            identities = Counter(row["supi"] for row in rows)
            addresses = Counter(row.get("smf", {}).get("ip") for row in rows if row.get("smf", {}).get("ip"))
            interfaces = Counter((row.get("ue", {}).get("podUid"), row.get("ue", {}).get("tun")) for row in rows)
            pfcp_sessions = Counter((row.get("upf", {}).get("upf"), row.get("upf", {}).get("pfcpSeid")) for row in rows)
            uplink_tunnels = Counter((row.get("upf", {}).get("upf"), row.get("upf", {}).get("uplinkTeid")) for row in rows)
            expected = {item["supi"]: item["slice"] for item in generation["allocation"]}
            unexpected = [row["supi"] for row in rows if row["supi"] not in expected]
            if unexpected:
                result["errors"].append(f"Residual runtime contexts: {len(unexpected)}")
            by_supi = {row["supi"]: row for row in rows}
            try:
                upf_epochs = json.loads(evidence.get("sources", {}).get("upf", {}).get("epoch", "{}"))
            except (TypeError, ValueError):
                upf_epochs = {}
            if not isinstance(upf_epochs, dict):
                upf_epochs = {}
            for supi, name in expected.items():
                service = self.services.get(name)
                if (not isinstance(service, dict) or not all(service.get(k) for k in ('pool', 'upf', 'dnn'))
                        or type(service.get('sst')) is not int or not isinstance(service.get('sd'), str)
                        or not isinstance(self.endpoints.get(name), str) or not self.endpoints[name].strip()):
                    raise EvidenceIntegrityFault('Explicit native service and endpoint binding is not commissioned')
                row = by_supi.get(supi, {})
                counts = result["slices"][name]
                amf, smf, upf, ue, probe = [row.get(source, {}) for source in ("amf", "smf", "upf", "ue", "traffic")]
                unique = identities[supi] == 1
                if row and (type(row.get("generation")) is not int or row["generation"] != generation["generation"]):
                    unique = False
                    result["errors"].append("Residual UE evidence from another generation")
                registered = unique and amf.get("registered") is True and self.fresh(amf.get("observedAt"), now, generation["created"])
                counts["registered"] += int(registered)
                ip = smf.get("ip")
                try:
                    network = ipaddress.ip_network(service['pool'])
                    address = ipaddress.ip_address(ip)
                    valid_ip = address in network and address not in {network.network_address, network.broadcast_address} and addresses[ip] == 1
                except (ValueError, TypeError):
                    valid_ip = False
                session_id = smf.get("sessionId")
                valid_session = isinstance(session_id, str) and session_id.isdigit() and 1 <= int(session_id) <= 255
                pdu = bool(registered and valid_session and type(smf.get("sessionCount")) is int and smf["sessionCount"] == 1
                            and smf.get("established") is True and type(smf.get("sst")) is int and smf["sst"] == service['sst']
                            and smf.get("sd") == service['sd'] and smf.get("dnn") == service['dnn']
                            and smf.get("upf") == service['upf'] and valid_ip
                           and self.fresh(smf.get("observedAt"), now, generation["created"]))
                counts["pduEstablished"] += int(pdu)
                traffic = bool(pdu and ue.get("running") is True and ue.get("podUid") and ue.get("tun")
                               and interfaces[(ue.get("podUid"), ue.get("tun"))] == 1
                               and ue.get("ip") == ip and ue.get("sessionId") == session_id
                                and upf.get("upf") == service['upf'] and upf.get("sessionId") == session_id
                               and upf.get("ip") == ip and isinstance(upf.get("pfcpSeid"), str)
                               and upf["pfcpSeid"].isdigit() and 0 < int(upf["pfcpSeid"]) < 2**64
                               and pfcp_sessions[(upf.get("upf"), upf.get("pfcpSeid"))] == 1
                               and uplink_tunnels[(upf.get("upf"), upf.get("uplinkTeid"))] == 1
                               and all(type(upf.get(key)) is int and 0 < upf[key] < 2**32 for key in ("uplinkTeid", "downlinkTeid"))
                               and probe.get("success") is True and probe.get("interface") == ue.get("tun")
                               and probe.get("podUid") == ue.get("podUid") and probe.get("sourceIp") == ip
                               and probe.get("sessionId") == session_id and probe.get("endpoint") == self.endpoints.get(name)
                               and type(probe.get("received")) is int and type(probe.get("transmitted")) is int
                               and probe["received"] >= 1
                               and probe.get("transmitted", 0) >= probe.get("received", 0)
                               and self.fresh(ue.get("observedAt"), now, generation["created"], future_skew=UE_UPF_FUTURE_SKEW_SECONDS)
                               and self.fresh(upf.get("observedAt"), now, generation["created"], future_skew=UE_UPF_FUTURE_SKEW_SECONDS)
                               and self.fresh(probe.get("observedAt"), now, generation["created"], future_skew=UE_UPF_FUTURE_SKEW_SECONDS))
                counts["trafficVerified"] += int(traffic)
                nas = row.get('nas', {})
                nas_valid = (isinstance(nas, dict) and unique
                    and row.get('generation') == generation['generation']
                    and type(nas.get('generation')) is int and nas.get('generation') == generation['generation']
                    and nas.get('supi') == supi and bool(row.get('ownedPodUid'))
                    and nas.get('podUid') == row.get('ownedPodUid')
                    and nas.get('source') == 'owned-ueransim-nr-cli-status'
                    and self.fresh(nas.get('observedAt'), now, generation['created']))
                denied = bool(nas_valid and nas.get('rmState') == 'RM-DEREGISTERED'
                    and nas.get('updateState') == '5U3-ROAMING-NOT-ALLOWED'
                    and isinstance(nas.get('mmState'), str) and nas['mmState'].startswith('MM-DEREGISTERED/'))
                counts["failed"] += int(denied or bool(row.get("failed")) or not unique and supi in by_supi)
                # Whitelist every field; never forward arbitrary collector payload/secrets.
                result["perUe"].append({"supi": supi, "slice": name, "generation": row.get("generation"), "registered": registered,
                                        "pduEstablished": pdu, "trafficVerified": traffic,
                                        "ip": ip if valid_ip else None, "sessionId": session_id,
                                        "podUid": ue.get("podUid") or (nas.get('podUid') if nas_valid else None), "interface": ue.get("tun"),
                                        "failureCode": 'ue.registration_rejected' if denied else None,
                                        "nas": {key: nas.get(key) for key in ('source', 'supi', 'generation', 'podUid', 'observedAt', 'rmState', 'mmState', 'updateState')} if nas_valid else None,
                                        "upf": smf.get("upf"), "endpoint": probe.get("endpoint"),
                                        "smContextRef": smf.get("smContextRef"), "dnn": smf.get("dnn"),
                                        "sst": smf.get("sst"), "sd": smf.get("sd"),
                                        "pfcpSeid": upf.get("pfcpSeid"), "upfEpoch": upf_epochs.get(service['upf']),
                                        "observedAt": probe.get("observedAt") if traffic else None})
            for key in COUNTERS:
                result[key] = sum(item[key] for item in result["slices"].values())
            complete = (not result["errors"] and not unexpected and result["failed"] == 0 and all(result[key] == result["requested"] for key in COUNTERS[:-1]))
            epoch = evidence.get("sources", {}).get("upf", {}).get("epoch")
            if self._generation != result["generation"] or self._epoch != epoch or self._last is None or now - self._last > self.max_age:
                self._since = None
            self._epoch = epoch
            self._generation, self._last = result["generation"], now
            if complete:
                self._since = now if self._since is None else self._since
                result["stableSince"] = timestamp(self._since)
                # Collection can take seconds: evaluation time cannot extend
                # the native observation window, nor may tolerated clock skew.
                # Compare durations within their own precision domains: raw
                # evaluation clocks versus serialized observation clocks.
                observed_duration = max(0, min(now - self._since,
                    seconds(evidence["observedAt"]) - seconds(result["stableSince"])))
                result["status"] = ("established" if result["requested"] else "stopped") if observed_duration >= self.stable_seconds else "verifying_traffic"
            else:
                self._since = None
                result["status"] = "degraded" if unexpected else "registering" if result["registered"] < result["requested"] else "establishing_pdu" if result["pduEstablished"] < result["requested"] else "verifying_traffic"
            result["observedAt"] = evidence["observedAt"]
        except (EvidenceError, ValueError, TypeError, KeyError, AttributeError) as exc:
            self.reset()
            result = blank_status(generation["generation"], generation["desired"])
            result.update(status="verification_unavailable", errors=[str(exc) if isinstance(exc, EvidenceUnavailable) else "Malformed identity evidence"])
        for item in result["slices"].values():
            item["status"] = result["status"]
        return result


def birth_proof(snapshot,device_id):
    """Pinned native incarnation and PDU path, never a desired-state identity."""
    from backend.onprem.core.errors import ContractError
    rows=[r for r in snapshot.get('devices',[]) if r.get('deviceId')==device_id]
    if len(rows)!=1:
        raise ContractError('population_birth_native_proof_missing')
    device=rows[0]
    return {'device':{**{k:device.get(k) for k in ('deviceId','supi','podUid','containerId','processEpoch')},
                      'sessionKeys':sorted(device.get('sessionKeys',[]))},
        'sessions':sorted(({k:r.get(k) for k in ('sessionKey','smContextRef','establishedEpoch','nativeUpfId','upfEpoch','ueIp','tun','dnn','snssai')}
                         for r in snapshot.get('perSession',[]) if r.get('deviceId')==device_id),key=lambda r:r['sessionKey'])}




def scope(snapshot):
    return {k: snapshot.get(k) for k in ('roundId', 'requestId', 'generation', 'fixedPopulation')}


@dataclass(frozen=True, eq=False)
class ResidentReleaseEvidence:
    scope_digest: str
    allocation_digest: str
    observed_at: float
    native_epochs: tuple
    _seal: object = field(default=None, repr=False, compare=False)

    def permits(self, snapshot, current, now):
        return (self._seal is _SEAL and self in _ISSUED and type(self.observed_at) in (int, float)
                and math.isfinite(self.observed_at) and is_fresh(self.observed_at, now, EVIDENCE_WINDOW)
                and bool(self.native_epochs)
                and len({epoch[0] for epoch in self.native_epochs}) == len(self.native_epochs)
                and all(len(epoch) == 3 and all(type(v) is str and bool(v) for v in epoch[:2])
                        and type(epoch[2]) is int and epoch[2] >= 0 for epoch in self.native_epochs)
                and snapshot.get('stage') == 'cleaning'
                and self.scope_digest == digest(scope(snapshot))
                and current.get('generation') == snapshot.get('generation')
                and self.allocation_digest == digest(current.get('allocation')))

    def consume(self):
        _ISSUED.discard(self)


def observed_release_evidence(snapshot, current, observed_at, native_epochs):
    """Only the native resource reader calls this after absence/policy checks.

    This receipt cannot be restored from public/private JSON. It grants lease
    release only, never Pod teardown, session deletion or a new traffic launch.
    """
    value = ResidentReleaseEvidence(digest(scope(snapshot)), digest(current['allocation']),
                                    observed_at, tuple(native_epochs), _SEAL)
    _ISSUED.add(value)
    return value


def empty_native_snapshot(raw, generation, now):
    """Require affirmative global absence; missing inventory fields fail closed."""
    from backend.onprem.core.time_codec import seconds
    if raw.get('schemaVersion') != 'cityverse.evidence/v1' or raw.get('generation') != generation or raw.get('ues') != []:
        return False
    sources = raw.get('sources', {})
    smf, amf, upf = [sources.get(key, {}) for key in ('smf', 'amf', 'upf')]
    if (smf.get('inventoryComplete') is not True or smf.get('schemaVersion') != 'cityverse.smf-oam/v2'
            or smf.get('consistency') != 'atomic-membership-and-projection' or not smf.get('bootEpoch')
            or type(smf.get('contextCount')) is not int or smf['contextCount'] != 0
            or type(amf.get('contextCount')) is not int or amf['contextCount'] != 0):
        return False
    inventories = upf.get('inventories', {})
    if set(inventories) != {'embb', 'urllc', 'mmtc', 'v2x'}:
        return False
    for row in [raw, smf, amf, upf, *inventories.values()]:
        if not is_fresh(seconds(row.get('observedAt')), now, EVIDENCE_WINDOW):
            return False
    return all(type(row.get('sessionCount')) is int and row['sessionCount'] == 0
               and type(row.get('residualCount')) is int and row['residualCount'] == 0
               and bool(row.get('epoch')) for row in inventories.values())


SOURCE = 'native-ueransim-device-sessions/v1'


FREE_RAN_SOURCE = 'native-free-ran-ue-single-session/v2'


NATIVE_DEVICE_SOURCES = frozenset((SOURCE,FREE_RAN_SOURCE))


_SEAL = object()


_ISSUED = weakref.WeakSet()


def never_started_pod(pod):
    """Kubernetes metadata is a necessary fence, never sufficient CRI proof."""
    meta, spec, status = pod.get('metadata', {}), pod.get('spec', {}), pod.get('status', {})
    if (not meta.get('uid') or not meta.get('resourceVersion') or meta.get('deletionTimestamp')
            or status.get('phase') != 'Pending' or status.get('podIP') or status.get('podIPs')
            or spec.get('ephemeralContainers') or not spec.get('nodeName')):
        raise EvidenceConflict('Exact scheduled never-started Pending Pod is required')
    for kind, field in (('containers', 'containerStatuses'), ('initContainers', 'initContainerStatuses')):
        names = [c['name'] for c in spec.get(kind, [])]
        rows = status.get(field)
        if (not names or len(names) != len(set(names)) or not isinstance(rows, list)
                or len(rows) != len(names) or {s.get('name') for s in rows} != set(names)):
            raise EvidenceUnavailable('Complete never-started application and init status is required')
        for row in rows:
            if (row.get('containerID') or row.get('imageID') or row.get('started') is True
                    or row.get('ready') is not False or type(row.get('restartCount')) is not int
                    or row['restartCount'] != 0 or row.get('lastState') != {}
                    or set(row.get('state', {})) != {'waiting'}
                    or not isinstance(row['state']['waiting'], dict)):
                raise EvidenceConflict('Previously executed or unknown container cannot be cancelled as unstarted')
    return meta['uid'], meta['resourceVersion']


def native_ue_container(pod):
    meta, spec, status = pod.get('metadata', {}), pod.get('spec', {}), pod.get('status', {})
    rows = status.get('containerStatuses', [])
    names = {c.get('name') for c in spec.get('containers', [])}
    if (not meta.get('uid') or not meta.get('resourceVersion') or not spec.get('nodeName')
            or spec.get('restartPolicy') != 'Never' or spec.get('ephemeralContainers')
            or any(spec.get(k) for k in ('hostPID', 'hostIPC', 'hostNetwork', 'shareProcessNamespace'))
            or names not in ({'ue'}, {'ue', 'traffic'}) or len(rows) != len(names) or {r.get('name') for r in rows} != names
            or status.get('phase') not in {'Running', 'Failed', 'Succeeded'}):
        raise EvidenceUnavailable('Exact non-restarting FreeRAN Pod required')
    ue = next(r for r in rows if r['name'] == 'ue')
    if (type(ue.get('restartCount')) is not int or ue['restartCount'] != 0 or ue.get('lastState') != {}
            or not ue.get('containerID') or not ue.get('imageID')
            or set(ue.get('state', {})) not in ({'running'}, {'terminated'})):
        raise EvidenceUnavailable('UE process identity or restart history unavailable')
    return ue


def stopped_native_ue_pod(pod):
    ue = native_ue_container(pod)
    terminal = ue['state'].get('terminated')
    if (not isinstance(terminal, dict) or ue.get('ready') is not False
            or terminal.get('containerID') != ue['containerID']
            or type(terminal.get('exitCode')) is not int or not terminal.get('finishedAt')):
        raise EvidenceUnavailable('Actual UE process termination is not observed')
    return ue


class RequestGuardDiagnostic:
    """Fixed status codes and bounded numbers; never exception text or locals."""
    source_codes = frozenset({'observation_expired', 'reconciliation_pending', 'ready',
        'generation_changed', 'native_status_unavailable'})
    outcomes = frozenset({'refreshed', 'not_ready', 'generation_changed', 'deadline_exhausted',
        'cancelled', 'native_error'})

    @classmethod
    def normalize(cls, value):
        if not isinstance(value, dict):
            return None
        result = {}
        if isinstance(value.get('sourceStatusCode'), str) and value['sourceStatusCode'] in cls.source_codes:
            result['sourceStatusCode'] = value['sourceStatusCode']
        if isinstance(value.get('refreshOutcome'), str) and value['refreshOutcome'] in cls.outcomes:
            result['refreshOutcome'] = value['refreshOutcome']
        for name, maximum in [('generation', 2**53), ('refreshAttempts', 2)]:
            number = value.get(name)
            if type(number) is int and 0 <= number <= maximum:
                result[name] = number
        for name, low, high in [('observationAgeSeconds', -10, 315576000), ('refreshDurationMs', 0, 3600000)]:
            number = value.get(name)
            if type(number) in (int, float) and low <= number <= high and math.isfinite(number):
                result[name] = number
        return result or None
