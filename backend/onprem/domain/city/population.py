"""Validate resident allocation and derive replacement manifests for its handoffs."""
from __future__ import annotations
from copy import deepcopy
from dataclasses import asdict
from dataclasses import dataclass
from typing import Any
import json
import math
import re


def validate_counts(body: Any) -> dict[str, int]:
    from backend.onprem.core.settings import SLICES
    if not isinstance(body, dict) or set(body) != set(SLICES):
        raise ValueError("Provide exactly embb, urllc, mmtc and v2x")
    if any(type(value) is not int or not 0 <= value <= 1000 for value in body.values()):
        raise ValueError("Each slice count must be an integer between 0 and 1000")
    if sum(body.values()) > 1000:
        raise ValueError("Total UE count must not exceed 1000")
    return {key: body[key] for key in SLICES}


def allocate(counts: dict[str, int]) -> list[dict[str, Any]]:
    """Stable credentials belong to immutable SUPI groups, not mutable slices."""
    from backend.onprem.core.settings import BASE_IMSI
    result = []
    offset = 0
    for name, count in counts.items():
        for _ in range(count):
            result.append({"supi": f"imsi-{BASE_IMSI + offset}", "slice": name,
                           "credentialGroup": offset // 250})
            offset += 1
    return result


def shards(allocation: list[dict[str, Any]], batch_size: int = 50) -> list[dict[str, Any]]:
    """A fixed-count UERANSIM process is a launch unit (at most 250 UEs).

    Smaller units enforce the registration ramp; never cross credential groups.
    """
    if type(batch_size) is not int or not 1 <= batch_size <= 250:
        raise ValueError("batch_size must be between 1 and 250")
    result: list[dict[str, Any]] = []
    for item in allocation:
        if 'device' in item:
            from backend.onprem.domain.intents.device_contracts import DeviceAllocation
            device=DeviceAllocation.from_dict(item['device'])
            if (device.supi,device.access_slice,device.credential_group)!=(item['supi'],item['slice'],item['credentialGroup']):
                raise ValueError('Device generation allocation identity mismatch')
            result.append({'slice':item['slice'],'credentialGroup':item['credentialGroup'],
                           'supis':[item['supi']],'device':device.to_dict(),
                           **{k:item[k] for k in ('podIndex','deviceBirthId','deviceBornAt',
                               'spatialAccess','sourceLocation','demandGroupId','servingCellId','demandProfile') if k in item}})
            continue
        if (not result or result[-1]["slice"] != item["slice"]
                or 'device' in result[-1]
                or result[-1].get('spatialAccess') != item.get('spatialAccess')
                or result[-1]["credentialGroup"] != item["credentialGroup"]
                or len(result[-1]["supis"]) >= batch_size):
            result.append({"slice": item["slice"], "credentialGroup": item["credentialGroup"], "supis": [], **({"spatialAccess": item["spatialAccess"]} if "spatialAccess" in item else {})})
        result[-1]["supis"].append(item["supi"])
    return result


class PopulationError(ValueError):
    def __init__(self, code, detail=''):
        self.code = code
        super().__init__(detail or code)


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.:/-]{0,199}', value):
        raise PopulationError('POPULATION_INVALID_IDENTITY')
    return value


def location(value):
    if not isinstance(value, dict):
        raise PopulationError('POPULATION_INVALID_LOCATION')
    # Preserve the authoritative spatial point/building binding, not arbitrary data.
    if 'position' in value:
        if set(value) - {'type', 'position', 'buildingId'} or value.get('type') != 'point':
            raise PopulationError('POPULATION_INVALID_LOCATION')
        point = value['position']
        if 'buildingId' in value:
            identifier(value['buildingId'])
    else:
        point = value
    if (not isinstance(point, dict) or set(point) != {'x', 'y'} or
            any(type(n) not in (int, float) or not math.isfinite(n) or not 0 <= n <= 24 for n in point.values())):
        raise PopulationError('POPULATION_INVALID_LOCATION')
    return deepcopy(value)


@dataclass(frozen=True)
class CityResident:
    citizen_id: str
    device_id: str
    supi: str
    credential_group: int
    network_scope: str
    enabled: bool = True
    subscription_ref: str = ''
    service_ids: tuple[str, ...] = ()

    def __post_init__(self):
        for name in ('citizen_id', 'device_id', 'network_scope'):
            identifier(getattr(self, name))
        if not isinstance(self.supi, str) or not re.fullmatch(r'imsi-[0-9]{5,15}', self.supi):
            raise PopulationError('POPULATION_INVALID_SUBSCRIPTION')
        if type(self.credential_group) is not int or not 0 <= self.credential_group <= 3:
            raise PopulationError('POPULATION_INVALID_CREDENTIAL_GROUP')
        if type(self.enabled) is not bool:
            raise PopulationError('POPULATION_INVALID_ENABLED')
        if self.subscription_ref:
            identifier(self.subscription_ref)
        if type(self.service_ids) is not tuple or len(set(self.service_ids)) != len(self.service_ids):
            raise PopulationError('POPULATION_INVALID_ENTITLEMENTS')
        for service_id in self.service_ids:
            identifier(service_id)

    def to_dict(self):
        return dict(asdict(self), service_ids=list(self.service_ids))


@dataclass(frozen=True)
class ResidentSubscriptionEvidence:
    """Private native-reader result, never accepted from an HTTP request.

    This is a read receipt, not subscription provisioning authority. The trusted
    producer must verify actual runtime credentials/services under a stable
    source revision; WebConsole copies and subscriber counts are insufficient.
    """
    commission_digest: str
    roster_digest: str
    population_revision: int
    allocation_revision: int
    residents: tuple[CityResident, ...]
    context: str
    namespace: str
    source_identity: str
    source_revision: str
    observed_at: float
    expires_at: float
    evidence_ref: str
    runtime_credentials_verified: bool

    def validate(self, binding, *, now):
        _validate_subscription_facts(self, binding)
        if (any(type(t) not in (int, float) or not math.isfinite(t)
                for t in (self.observed_at, self.expires_at, now))
                or not self.observed_at <= now < self.expires_at):
            raise PopulationError('POPULATION_NATIVE_SUBSCRIPTION_EVIDENCE_REQUIRED')


@dataclass(frozen=True)
class BootstrapResidentSubscriptionEvidence:
    """Operation-bound native adoption evidence, with no observation lease."""
    commission_digest: str
    roster_digest: str
    population_revision: int
    allocation_revision: int
    residents: tuple[CityResident, ...]
    context: str
    namespace: str
    source_identity: str
    source_revision: str
    observed_at: float
    evidence_ref: str
    runtime_credentials_verified: bool
    _commission: object
    _current_basis: object
    _run_identity: object

    def validate(self, binding, *, now):
        from backend.onprem.domain.evidence.bootstrap import BootstrapCurrentBasis
        _validate_subscription_facts(self, binding)
        if (type(self._current_basis) is not BootstrapCurrentBasis
                or self._current_basis.reconciliation_claim is not None
                or self._commission.digest != self.commission_digest
                or any(type(t) not in (int, float) or not math.isfinite(t) for t in (self.observed_at, now))
                or self.observed_at > now):
            raise PopulationError('POPULATION_NATIVE_SUBSCRIPTION_EVIDENCE_REQUIRED')
        self._current_basis.assert_write_current(operation_id=self.commission_digest + ':adopt-population',
            commission=self._commission, run_identity=self._run_identity)


def _validate_subscription_facts(self, binding):
    if (self.commission_digest != binding['digest']
                or not isinstance(self.roster_digest, str) or re.fullmatch(r'[0-9a-f]{64}', self.roster_digest) is None
                or any(type(n) is not int or n < 0 for n in (self.population_revision, self.allocation_revision))
                or type(self.residents) is not tuple or any(type(r) is not CityResident for r in self.residents)
                or len({r.device_id for r in self.residents}) != len(self.residents)
                or {r.device_id: canonical(r.to_dict()) for r in self.residents}
                   != {r['device_id']: canonical(r) for r in binding['residents']}
                or self.runtime_credentials_verified is not True
                or any(not isinstance(s, str) or not s for s in
                       (self.context, self.namespace, self.source_identity, self.source_revision, self.evidence_ref))):
        raise PopulationError('POPULATION_NATIVE_SUBSCRIPTION_EVIDENCE_REQUIRED')


@dataclass(frozen=True)
class GroupRequest:
    group_id: str
    count: int
    position: dict
    device_ids: tuple[str, ...] = ()

    def __post_init__(self):
        identifier(self.group_id)
        if type(self.count) is not int or not 1 <= self.count <= 10000:
            raise PopulationError('POPULATION_INVALID_COUNT')
        ids = tuple(self.device_ids)
        for item in ids:
            identifier(item)
        if ids and (len(ids) != self.count or len(set(ids)) != len(ids)):
            raise PopulationError('POPULATION_INVALID_SELECTION')
        object.__setattr__(self, 'device_ids', ids)
        object.__setattr__(self, 'position', location(self.position))

    def to_dict(self):
        return asdict(self)


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)


def validate_reservation(expected, actual):
    """Compare one owned reservation, independently of neighbouring revisions."""
    if (actual is None or actual.get('state', actual.get('status')) not in (None, 'active', 'reserved')
            or actual.get('allocations') != expected.get('allocations')
            or actual.get('populationRevision') != expected.get('populationRevision')):
        raise PopulationError('POPULATION_ALLOCATION_CHANGED')
    return actual


def group_requests(body):
    groups = body.get('demandGroups')
    if not groups:
        raise PopulationError('POPULATION_LOCATION_REQUIRED')
    return tuple(GroupRequest(g['groupId'], g['ueCount'], g['sourceLocation'],
                              tuple(g.get('deviceIds', ()))) for g in groups)


def validate_population_delta(value):
    if not isinstance(value, dict) or set(value) != {'expected_population_revision', 'add_counts', 'remove_device_ids'}:
        raise ValueError('Exact population delta fields required')
    counts = validate_counts(value['add_counts'])
    revision, removes = value['expected_population_revision'], value['remove_device_ids']
    if (type(revision) is not int or revision < 0 or not isinstance(removes, list)
            or len(removes) > 100 or any(not isinstance(d, str) or not 0 < len(d) <= 256 for d in removes)
            or len(set(removes)) != len(removes) or not (any(counts.values()) or removes)):
        raise ValueError('Invalid population delta')
    return dict(expected_population_revision=revision, add_counts=counts, remove_device_ids=sorted(removes))

from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault



def resident_manifest(original, handoff):
    manifest = deepcopy(original)
    annotations = manifest['metadata']['annotations']
    if (set(handoff) != {'operationId', 'ownerId', 'scenarioRunId', 'requestId', 'generation', 'ueId', 'demandId',
                         'supi', 'oldSessionKey', 'oldPodUid', 'oldNativeJobId', 'endpoint', 'targetGnbId',
                         'originGnbId', 'targetGnbUid', 'commissionDigest', 'dnn', 'sst', 'sd'}
            or manifest['kind'] != 'Pod' or annotations.get('cityverse.io/ue-lifecycle-owner') != 'resident-population'
            or json.loads(annotations['cityverse.io/supis']) != [handoff['supi']]
            or not re.fullmatch(r'[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?', handoff['endpoint'])):
        raise EvidenceConflict('Exact resident handoff manifest scope required')
    spatial = json.loads(annotations['cityverse.io/spatial-access'])
    # Commissioned FreeRAN residents have a static init-time DNS endpoint.
    if set(spatial) != {'endpoint'}:
        raise EvidenceIntegrityFault('Unsupported resident spatial access schema')
    env = [e for c in manifest['spec']['initContainers'] if c['name'] == 'config'
           for e in c['env'] if e['name'] == 'GNB_HOST']
    if len(env) != 1 or env[0].get('value') != spatial['endpoint']:
        raise EvidenceConflict('Exact original resident RAN endpoint required')
    env[0]['value'] = handoff['endpoint']
    annotations['cityverse.io/spatial-access'] = json.dumps({'endpoint': handoff['endpoint']}, sort_keys=True)
    annotations['cityverse.io/reattach-operation'] = handoff['operationId']
    return manifest
