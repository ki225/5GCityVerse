"""Prepare native admission and describe evidence for reservation failures."""
from backend.onprem.core.time_codec import COMMISSION_MAX_AGE_SECONDS
from backend.onprem.domain.intents.admission_contracts import AdmissionIdentity
from dataclasses import dataclass
import json
import hashlib
import time
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import (
    configured_profile,
    configured_session_profile,
    matches_service_types,
)
from backend.onprem.domain.evidence.observations import ObservationSnapshot
from backend.onprem.domain.intents.planning_window import PlanningError




def reserved_identities(reservation):
    return frozenset(AdmissionIdentity(reservation.network_scope,r.supi,r.pdu_session_id,r.nonce).token
                     for r in reservation.allocation)


@dataclass(frozen=True)
class ReservedAdmissionCohort:
    whole:object
    allocation:tuple

    @property
    def network_scope(self): return self.whole.network_scope
    @property
    def created_at(self): return self.whole.created_at
    @property
    def valid_until(self): return self.whole.valid_until
    def to_dict(self):
        from dataclasses import asdict
        value=self.whole.to_dict()
        value['whole_launch_counts']=value.pop('counts')
        value['allocation']=[asdict(r) for r in self.allocation]
        return value


class ReservedServiceCatalog:
    """Pinned future-launch classification; scenario names are not service proof."""
    def __init__(self,scenarios):
        self.scenarios=scenarios

    def __call__(self,body,reservation):
        if reservation.devices:
            # A physical-device count cannot classify two applications by SUPI.
            # These records came from the pinned server launch profile, not body.
            devices={d.supi:d for d in reservation.devices}
            owners={}
            if reservation.launch_profile_id.startswith('current-free-ran-'):
                from backend.onprem.domain.scenarios.demand import bind_scenarios
                owners={r['supi']:r for r in bind_scenarios(body,
                    [{'supi':r.supi,'slice':r.slice} for r in reservation.allocation])}
            result={}
            for reserved in reservation.allocation:
                specs=[s for s in devices[reserved.supi].sessions if s.session_id==reserved.session_id]
                if len(specs)!=1:
                    raise PlanningError('needs_definition:reserved_logical_session_classification_missing')
                spec=specs[0]
                profile_id=configured_session_profile(spec)
                if owners:
                    owner=owners[reserved.supi]
                    configured=self.scenarios.get(owner['scenario'])
                    if not isinstance(configured,dict) or not configured.get('configuration_id'):
                        raise PlanningError('needs_definition:future_launch_classification_missing')
                    profile_id=configured_profile(owner['scenario'],spec.service_type,reserved.slice)
                token=AdmissionIdentity(reservation.network_scope,reserved.supi,reserved.pdu_session_id,reserved.nonce).token
                result[token]={'service_type':spec.service_type,'region':spec.region,
                    'service_profile_id':profile_id,
                    'application_ids':list(spec.applications),
                    'configuration_id':'device-profile:'+reservation.launch_profile_id+':'+reservation.version,
                    'source':'configured-city-launch-classification/v1'}
                if owners:
                    from backend.onprem.domain.intents.scope import declared_regions
                    result[token]['spatial_regions']=declared_regions(owners[reserved.supi])
            return result
        from backend.onprem.domain.scenarios.demand import bind_scenarios
        owners=bind_scenarios(body,[{'supi':r.supi,'slice':r.slice} for r in reservation.allocation])
        by_supi={r.supi:r for r in reservation.allocation}
        result={}
        for owner in owners:
            row=self.scenarios.get(owner['scenario'])
            if not isinstance(row,dict) or not row.get('configuration_id'):
                raise PlanningError('needs_definition:future_launch_classification_missing')
            reserved=by_supi[owner['supi']]
            token=AdmissionIdentity(reservation.network_scope,reserved.supi,reserved.pdu_session_id,reserved.nonce).token
            result[token]=dict(row,source='configured-city-launch-classification/v1',
                service_profile_id=configured_profile(owner['scenario'],row['service_type'],reserved.slice))
        return result


def selected_reserved_cohort(intent,reservation,classification):
    selected=[]
    selector=intent.selector
    for row in reservation.allocation:
        token=AdmissionIdentity(reservation.network_scope,row.supi,row.pdu_session_id,row.nonce).token
        if selector.supis and row.supi not in selector.supis:
            continue
        record=classification.get(token,{})
        if record.get('source')!='configured-city-launch-classification/v1' or not record.get('configuration_id'):
            raise PlanningError('needs_definition:future_launch_classification_missing')
        if not matches_service_types(selector.service_types,record.get('service_type'),record.get('service_profile_id','')):
            continue
        from backend.onprem.domain.intents.scope import matches_regions
        if not matches_regions(selector.regions,record.get('region'),record.get('spatial_regions',())):
            continue
        checks=((selector.slice_ids,'slice_instance_id'),)
        if any(values and record.get(field) is not None and record[field] not in values for values,field in checks):
            continue
        if any(values and not record.get(field) for values,field in checks):
            raise PlanningError('needs_definition:future_selector_classification_missing')
        if selector.applications:
            apps=set(record.get('application_ids',()))
            if not apps:
                raise PlanningError('needs_definition:future_application_classification_missing')
            if not apps & set(selector.applications):
                continue
            if not apps<=set(selector.applications):
                raise PlanningError('needs_definition:unsupported_reserved_application_granularity')
        selected.append(row)
    if not selected:
        raise PlanningError('needs_definition:no_matching_reserved_service_sessions')
    return ReservedAdmissionCohort(reservation,tuple(selected))


class NativePreTrafficObservationSource:
    """Real resource and whole-NF readers; no UE throughput or zero-load fallback."""
    def __init__(self,resource_telemetry,nf_load_reader,*,clock=time.time,maximum_age_seconds=COMMISSION_MAX_AGE_SECONDS):
        self.resource_telemetry,self.nf_load_reader=resource_telemetry,nf_load_reader
        self.clock,self.maximum_age=clock,maximum_age_seconds

    async def snapshot_reserved(self,intent,reservation):
        from backend.onprem.intents.application.execution import invoke
        if self.nf_load_reader is None or self.resource_telemetry is None:
            raise PlanningError('needs_measurement:native_whole_nf_load_reader_missing')
        load=await invoke(self.nf_load_reader.collect)
        resources=await invoke(self.resource_telemetry.collect,(),())
        metrics=tuple(load.get('metrics',()))+tuple(resources.get('metrics',()))
        if not metrics:
            raise PlanningError('needs_measurement:native_nf_counters_not_ready')
        memberships=load.get('target_measurement_ids',())
        memberships=tuple(memberships.items()) if isinstance(memberships,dict) else tuple(memberships)
        versions=tuple(sorted(resources.get('target_versions',{}).items()))
        observed=min(m.observed_at for m in metrics)
        content=json.dumps([versions,[m.__dict__ for m in metrics]],sort_keys=True,allow_nan=False)
        identity=hashlib.sha256(content.encode()).hexdigest()
        return ObservationSnapshot(identity,observed,hashlib.sha256(json.dumps(versions).encode()).hexdigest(),
            (),metrics,tuple(sorted(resources.get('available_resources',{}).items())),
            maximum_age_seconds=self.maximum_age,target_versions=versions,target_measurement_ids=memberships)


class PreTrafficAdmissionPlanner:
    """Retired online planning entry, kept only for an explicit caller error."""

    async def plan(self,intent,body,reservation,*,cohort=None,target_constraint=None):
        raise PlanningError('legacy_ai_planning_retired:pretraffic_selection')


class PreTrafficAdmissionPreparer:
    """Historical pretraffic cleanup/readback; new model-driven preparation is retired."""
    def __init__(self,controller,planner,admission_coordinator,*,profile_reader,network_scope,classification_reader=None,clock=time.time):
        self.controller,self.planner,self.coordinator=controller,planner,admission_coordinator
        self.profile_reader,self.network_scope,self.clock=profile_reader,network_scope,clock
        self.classification_reader=classification_reader

    def has_bootstrap(self,operation_id,owner):
        bridge=getattr(self.planner,'bootstrap',None)
        return bridge is not None and bridge.current(operation_id,owner) is not None

    async def compensate_bootstrap(self,operation_id,owner,*,native_gone=False):
        bridge=getattr(self.planner,'bootstrap',None)
        if bridge is None or not self.has_bootstrap(operation_id,owner):
            return {'restored':True}
        return await bridge.compensate(operation_id,owner,self.controller,native_gone=native_gone)

    async def validate_before_start(self,operation_id,owner):
        bridge=getattr(self.planner,'bootstrap',None)
        if bridge:
            await bridge.validate_before_start(operation_id,owner)

    async def __call__(self,intent,body,operation_id,*,owner):
        # Refuse before UE reservation, model selection, or native installation.
        raise PlanningError('legacy_ai_planning_retired:pretraffic_preparation')


def verify_resident_observation(repository, raw, sessions):
    marker = raw.get('fixedPopulation')
    if marker is None:
        return
    from backend.onprem.domain.city.population import validate_reservation
    from backend.onprem.domain.city.population import PopulationError
    if repository is None or not isinstance(marker, dict):
        raise ContractError('resident_population_lease_unavailable')
    try:
        reservation = validate_reservation(marker, repository.reservation(marker['owner']))
    except PopulationError:
        raise ContractError('resident_population_lease_changed') from None
    if not reservation or marker.get('owner') != raw.get('requestId'):
        raise ContractError('resident_population_owner_mismatch')
    allocations = reservation.get('allocations', ())
    expected = {row.get('deviceId'): row.get('supi') for row in allocations}
    if (not expected or None in expected or len(expected) != len(allocations)
            or any(not isinstance(value, str) or not value for value in expected.values())):
        raise ContractError('resident_population_allocation_invalid')
    devices = raw.get('devices', ())
    if (len(devices) != len(expected)
            or {row.get('deviceId'): row.get('supi') for row in devices} != expected
            or {row.get('deviceId') for row in sessions} != set(expected)
            or any(expected.get(row.get('deviceId')) != row.get('supi') for row in sessions)):
        raise ContractError('resident_population_observation_scope_changed')

from backend.onprem.core.errors import EvidenceError
from backend.onprem.domain.intents.admission_contracts import BootstrapBlocked
from backend.onprem.storage.ue.generations import HeldUERepository
from backend.onprem.domain.intents.device_contracts import UEAdmissionLaunchProfile
from backend.onprem.runtime.ue.devices import current_device_launch_contract
from backend.onprem.runtime.policy.pending_admission import PreparedSessionAdmissions


class BootstrapPreparationPending(BootstrapBlocked):
    """Durable same-operation work exists; do not release its held UE."""


class BootstrapPreparationRecovery(BootstrapBlocked):
    """An original dispatch is uncertain; keep all ownership for readback."""


"""Typed FreeRAN launch reservation using the existing baseline SMF selection.

This port reserves identities, not network capacity or a new UPF route. It must
never replace a configured pre-traffic selection or infrastructure planner.
"""


class BaselineDeviceAdmissionPreparer:
    def __init__(self, controller, *, profile_reader, authority, network_scope, clock=time.time):
        self.controller = controller
        self.profile_reader = profile_reader
        self.authority = authority
        self.network_scope = network_scope
        self.clock = clock

    async def capabilities(self):
        from backend.onprem.intents.application.execution import invoke
        try:
            profile = await invoke(self.profile_reader, {}) if self.profile_reader else None
        except Exception:
            profile = None  # Archived measurement is diagnostic, never launch authority.
        driver = getattr(self.controller, 'driver', None)
        historical_valid = (type(profile) is UEAdmissionLaunchProfile
            and profile.source == 'native-ue-device-launch-profile/v2'
            and bool(profile.device_sessions) and self.clock() < profile.valid_until
            and getattr(driver, 'backend', None) == 'free-ran-ue'
            and getattr(driver, 'reservation_configuration_digest', None) == profile.configuration_digest
            and getattr(driver, 'image', '').split('@')[-1] == profile.image_digest)
        try:
            current_device_launch_contract(driver)
            ready, reason = True, None
        except ContractError as error:
            ready, reason = False, str(error)
        return {'configured': True, 'mode': 'baseline-device-reservation',
            'profile_required': False, 'launch_contract_ready': ready,
            'launch_contract_source': 'current-server-free-ran-config/v1',
            'profile_valid': historical_valid, 'changes_selection': False,
            'profile_valid_until': profile.valid_until if historical_valid else None,
            'reason_code': reason, 'source': 'current-server-free-ran-config/v1',
            'service_effect_verified': False}

    async def __call__(self, intent, body, operation_id, *, owner):
        from backend.onprem.domain.scenarios.demand import slice_counts, validate_scenario_request

        if intent.definition_issues(self.authority):
            raise ContractError('needs_definition:baseline_device_policy_authority')
        valid = validate_scenario_request(body)
        if valid['strategy'] != 'none':
            raise ContractError('baseline_device_requires_formal_none_traffic')
        driver = getattr(self.controller, 'driver', None)
        if getattr(driver, 'backend', None) != 'free-ran-ue':
            raise ContractError('baseline_device_requires_free_ran_ue_driver')
        launch_contract = current_device_launch_contract(driver)
        # UEController.reserve independently checks current native empty fleet,
        # exact image/compiler digest, mutation fences and the durable hold CAS.
        try:
            held = await self.controller.reserve(slice_counts(valid), owner_id=owner,
                operation_id=operation_id, request_id=valid['requestId'],
                network_scope=self.network_scope,
                valid_until=intent.valid_until, launch_contract=launch_contract)
        except EvidenceError as error:
            annotate_reservation_failure(error)
            raise
        if not held.devices:
            raise ContractError('baseline_device_typed_reservation_required')
        return PreparedSessionAdmissions(valid['requestId'], held.reservation_id,
            held.version, (), selection_required=False,
            source='native-baseline-device-reservation/v1', held_ue_allocation=held.to_dict())

    def validate_before_start(self, operation_id, owner):
        held = HeldUERepository(self.controller.store).current()
        if (held is None or not held.devices or not held.active(self.clock())
                or (held.operation_id, held.owner_id) != (operation_id, owner)):
            raise ContractError('baseline_device_current_reservation_changed')


def configured_baseline_device_admission(context, config, authority):
    """Explicit operator opt-in; required selection gates cannot be overridden."""
    enabled = config.get('baseline_device_admission', False)
    if type(enabled) is not bool:
        raise ContractError('baseline_device_admission_requires_boolean')
    if not enabled:
        return None
    if config.get('requires_pre_traffic_admission') is True:
        raise ContractError('baseline_device_cannot_replace_required_pretraffic_selection')
    if getattr(context, 'intent_pre_traffic_admission', None) is not None:
        raise ContractError('baseline_device_cannot_replace_configured_pretraffic_admission')
    profile_data = config.get('ue_launch_profile')
    try:
        profile = UEAdmissionLaunchProfile.from_dict(profile_data) if profile_data else None
    except (ContractError, TypeError, ValueError):
        profile = None
    return BaselineDeviceAdmissionPreparer(context.ue_controller,
        profile_reader=lambda _body: profile, authority=authority,
        network_scope=config.get('session_inventory', {}).get('network_scope', ''))

_RESERVATION_MESSAGES = {
 'Durable UE retirement quarantine blocks controller mutation':'retirement_quarantine',
 'needs_measurement:commissioned_ue_launch_profile_missing':'launch_profile_missing',
 'needs_measurement:ue_launch_profile_differs_from_driver':'initializer_profile_mismatch',
 'needs_measurement:multi_session_driver_profile_missing':'device_profile_mismatch',
 'Empty native fleet is required before reserving new sessions':'canonical_fleet_not_empty',
 'needs_measurement:fresh_empty_native_fleet_required':'fresh_empty_fleet_unconfirmed',
}


_RESERVATION_CODES = frozenset(_RESERVATION_MESSAGES.values()) | {'native_evidence_unavailable'}


def annotate_reservation_failure(error):
    from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
    if type(error) in (EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable):
        error.reservationDiagnostic={'schemaVersion':'cityverse.reservation-diagnostic/v1',
            'reasonCode':_RESERVATION_MESSAGES.get(str(error),'native_evidence_unavailable')}
    return error


def project_reservation_failure(error):
    from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
    value=getattr(error,'reservationDiagnostic',None)
    if (type(error) in (EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable) and type(value) is dict
            and value.get('schemaVersion')=='cityverse.reservation-diagnostic/v1'
            and value.get('reasonCode') in _RESERVATION_CODES):
        return {'schemaVersion':value['schemaVersion'],'reasonCode':value['reasonCode']}
    return None
