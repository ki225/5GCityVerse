"""Validate bounded evidence and native diagnostics for intent effects."""
from dataclasses import asdict, dataclass
import json
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.contracts import SessionKey, finite, required, strict_fields




@dataclass(frozen=True)
class PathEvidence:
    evidence_id: str
    intent_id: str
    operation_id: str
    round_id: str
    generation: int
    session_key: str
    upf_target_id: str
    upf_epoch: str
    pfcp_seid: str
    pdr_ids: tuple[int, ...]
    far_ids: tuple[int, ...]
    application_instance_id: str
    application_pod_uid: str
    endpoint_revision: str
    flow_id: str
    receiver_id: str
    native_evidence_refs: tuple[str, ...]
    window_started_at: float
    observed_at: float
    source: str = 'native-service-path/v1'

    def __post_init__(self):
        for name in ('evidence_id', 'intent_id', 'operation_id', 'round_id', 'session_key',
                     'upf_target_id', 'upf_epoch', 'pfcp_seid', 'application_instance_id',
                     'application_pod_uid', 'endpoint_revision', 'flow_id', 'receiver_id'):
            if len(required(getattr(self, name), name)) > 4096:
                raise ContractError('path evidence identity too large')
        try:
            identity = json.loads(self.session_key)
            if not isinstance(identity, list) or len(identity) != 4:
                raise ValueError
            SessionKey(*identity)
        except (ValueError, TypeError):
            raise ContractError('path evidence requires an established exact session') from None
        if type(self.generation) is not int or self.generation < 1 or self.source != 'native-service-path/v1':
            raise ContractError('invalid native path scope')
        for name in ('pdr_ids', 'far_ids'):
            values = tuple(getattr(self, name))
            if not 1 <= len(values) <= 256 or len(values) != len(set(values)) or any(type(v) is not int or v < 0 for v in values):
                raise ContractError('native forwarding rules are missing or malformed')
            object.__setattr__(self, name, values)
        refs = tuple(self.native_evidence_refs)
        if not 2 <= len(refs) <= 16 or any(not isinstance(v, str) or not 1 <= len(v) <= 1024 for v in refs):
            raise ContractError('independent forwarding and receiver evidence required')
        object.__setattr__(self, 'native_evidence_refs', refs)
        finite(self.window_started_at, 'path window start')
        finite(self.observed_at, 'path observed_at')
        if self.window_started_at >= self.observed_at:
            raise ContractError('path evidence requires a nonempty receiver window')

    to_dict = asdict

    @classmethod
    def from_dict(cls, value):
        strict_fields(value, set(cls.__dataclass_fields__))
        try:
            return cls(**value)
        except TypeError:
            raise ContractError('missing native path evidence fields') from None


@dataclass(frozen=True)
class EffectVerdict:
    installation: str
    routing: str
    sla: str
    protected_services: str
    comparability: str
    restoration: str = 'not_applicable'

    def __post_init__(self):
        if any(getattr(self, name) not in {'passed', 'failed', 'unknown', 'not_applicable'}
               for name in self.__dataclass_fields__):
            raise ContractError('invalid effect verdict')

    @property
    def service_effect_verified(self):
        return all(getattr(self, key) == 'passed' for key in ('installation', 'routing', 'sla', 'protected_services'))

    @property
    def improvement_comparable(self):
        return self.comparability == 'passed'

    def to_dict(self):
        return dict(asdict(self), service_effect_verified=self.service_effect_verified,
                    improvement_comparable=self.improvement_comparable)

CONSISTENCY_REASONS=frozenset({'native_consistency_authority_unavailable','native_consistency_authority_changed',

    'native_consistency_original_deadline_expired','native_consistency_complete_census_required',

    'native_consistency_census_identity_changed'})



NATIVE_READ_STAGES=frozenset({'native_device_observe','registry_transport','smf_inventory_transport','registry_open','census_read','census_validate','upf_validate','session_validate',

    'classification','owner_binding','registry_close','integration_batch','integration_owner',

    'device_generation','device_status','device_verify','device_cohort','device_identity',

    'device_profile','device_spatial','device_generation_close'})



REASONS=frozenset({'Incomplete native census','Missing full native UPF census','Ambiguous native UPF census',

    'Commissioned UPF changed','Ambiguous native session generation','Native UPF identity changed',

    'Native device session identity changed','Generation changed','Trusted device observer required',

    'Current native cohort changed','Current native incarnation changed','Logical session not commissioned',

    'Native session proof differs','Generation changed during classification',

    'native_device_classification_not_verified','native_session_inventory_binding_unavailable',

    'native_session_classification_not_commissioned','native_ue_classification_not_verified'})



REASONS=REASONS | frozenset(['Explicit descriptor scope required', 'FreeRAN current reciprocal native attachment missing', 'FreeRAN device observer cannot attest multiple PDU sessions', 'Native PDU belongs to a different process', 'Native PDU differs from exact reserved admission identity', 'Native PDU does not match commissioned device session', 'Native device SMF or UPF incarnation mismatch', 'Native device establishment proof incomplete', 'Native device incarnation missing', 'Native device logical session coverage incomplete', 'Native device observer schema or generation mismatch', 'Native device proof stale or predates generation', 'Native device session coverage malformed', 'Native physical device coverage incomplete', 'authoritative_current_upf_registry_required', 'bounded_current_upf_kernel_read_failed', 'bounded_original_topology_clock_required', 'complete_registered_upf_census_required', 'current_registered_upf_kernel_unavailable', 'current_upf_closing_attestation_required', 'current_upf_kernel_response_invalid', 'current_upf_registry_changed_during_observation', 'current_upf_registry_controller_not_configured', 'duplicate_native_upf', 'exact_inactive_owned_cleanup_binding_required', 'incomplete_current_upf_authority', 'invalid_current_upf_consumer_configuration', 'native_upf_census_stale', 'native_upf_incarnation_changed', 'native_upf_lifecycle_authority_changed', 'native_upf_target_changed', 'original_native_upf_source_clock_expired', 'partial_native_upf_lifecycle_authority', 'partial_registered_upf_kernels', 'registered_upf_kernel_census_differs', 'registered_upf_scope_required', 'typed_current_upf_registry_required', 'unregistered_native_upf', 'upf_evidence_pod_changed', 'upf_evidence_route_scope_changed', 'upf_kernel_clock_missing'])



REASONS=REASONS | frozenset(['A fixed native SMF origin and bounded timeout are required', 'Authenticated current UPF registry required', 'Bounded Kubernetes request failed', 'Bounded cgroup response unavailable', 'Bounded native response rejected', 'Bounded timeout required', 'CPU resize would restart the container', 'Commissioned template and verified placement capacity required', 'Complete current UPF registry response unavailable', 'Exact Pod and container names required', 'Exact-session native endpoint is not commissioned', 'Explicit CPU/memory requests and limits are required', 'Fixed context, namespace and bounded timeout required', 'Fixed controller origin and bounded timeout required', 'Foreign policy must not be overwritten during compensation', 'Fresh complete native session inventory is required', 'Fresh current native UPF readback required', 'Fresh exact-Pod memory observation required', 'Incomplete cgroup counters', 'Invalid native response', 'Invalid pending native readback', 'Memory resize continuity has not been commissioned', 'NF Pod is outside commissioned scope', 'NF has a foreign effective owner', 'Native CPU throttling counters unavailable', 'Native Kubernetes call failed', 'Native QER/PDR inventory is incomplete', 'Native QER/PDR topology changed; compensation blocked', 'Native UPF readback pending; bounded deadline elapsed', 'Native UPF readback target changed', 'Native UPF state unavailable', 'Native controller outcome requires readback', 'Native controller route is outside configured scope', 'Native in-place resize and observations are not configured', 'Native inventory does not match exact session cohort', 'Native node state unavailable', 'Native object required', 'Native read rejected', 'Native session QER outcome requires readback', 'Native session capability or independent inventory is unavailable', 'Native session identity differs from requested key', 'Native session identity is incomplete', 'Node acquisition requires a new provider resource identity', 'Node has a foreign owner', 'Node has insufficient allocatable capacity', 'Node is not Ready', 'Node is under resource pressure', 'Node must be drained before release', 'Node operation owner changed', 'Node pool is not commissioned', 'Only CPU and memory resize is supported', 'Pod changed before resize', 'Pod ownership changed; compensation blocked', 'Pod resources were changed by another operator', 'Provider capacity or budget is exhausted', 'QoS operation requires sessions', 'QoS rates exceed commissioned range', 'RAM shrink would exceed current working set', 'Rate allocation must cover all selected sessions', 'Requests exceed limits', 'Resize requires an exact running NF container', 'Resource quantities must be positive', 'Rollback RAM would be unsafe', 'SMF did not acknowledge the exact session', 'Session changed before QER write', 'Session has a different effective policy owner', 'Session identity changed; refusing compensation', 'Shared NF service impact scope is incomplete', 'UPF activation proof changed before SMF selection', 'UPF belongs to another intent', 'UPF creation cannot overwrite an existing instance', 'UPF data path must be ready before session assignment', 'UPF drain owner changed', 'UPF operation owner changed', 'Unaccepted native response', 'Unique nonempty exact session policy keys are required', 'Unknown assignment parameters', 'Unsupported Kubernetes memory quantity', 'ambiguous_or_unbounded_commissioned_upf_registry', 'canonical_native_upf_uuid_required', 'commissioned_upf_admission_authority_changed', 'commissioned_upf_admission_binding_missing', 'commissioned_upf_evidence_pod_mismatch', 'commissioned_upf_exporter_alias_forbidden', 'commissioned_upf_incarnation_alias', 'commissioned_upf_prefix_overlap', 'commissioned_upf_registry_stale', 'commissioned_upf_slot_binding_mismatch', 'incomplete_commissioned_upf_identity', 'incomplete_commissioned_upf_owner', 'invalid_commissioned_upf_name', 'invalid_commissioned_upf_revision_or_clock', 'invalid_commissioned_upf_state', 'nonregistered_upf_admission_forbidden', 'registered_upf_binding_required', 'registered_upf_census_proof_required', 'typed_commissioned_upf_registry_required', 'uncommissioned_upf_evidence_strategy', 'unsupported_granularity: session AMBR cannot isolate QoS flows'])



REASONS=REASONS | frozenset(['Complete native device SMF census unavailable', 'Explicit commissioned device driver and native scope required', 'Explicit device UPF collector target mapping required', 'Installed PDU downlink FAR does not reach commissioned spatial gNB', 'Multiple or foreign UE processes in device Pod', 'Native AMF registration ambiguous', 'Native AMF registration not established', 'Native AMF/SMF source unavailable', 'Native PDU TUN/IP ambiguous', 'Native PDU list malformed', 'Native SMF census changed during device observation', 'Native SMF/PFCP/kernel/TUN path proof mismatch', 'Native UE MM registration not established', 'Native UE search destination differs from commissioned isolated gNB', 'Native UPF UUID changed', 'Native UPF incarnation changed during device observation', 'Native UPF target not commissioned', 'Native complete UPF sources unavailable', 'Native device Pod namespace overlay forbidden', 'Native device Pod ownership mismatch', 'Native device Pod predates allocation', 'Native device Pod security or volume specification changed', 'Native device Pod/process changed during observation', 'Native device access gNB association missing', 'Native device census identity malformed', 'Native device commissioned gNB endpoint proof mismatch', 'Native device container not running', 'Native device container overlay forbidden', 'Native device credential/config init incomplete', 'Native device generation changed during observation', 'Native device generation missing', 'Native device observation exceeded freshness deadline', 'Native device pinned image or container incarnation mismatch', 'Native device process incarnation unavailable', 'Native device read or connectivity probe failed', 'Native device sealed container specification changed', 'Native device session not in sealed configuration', 'Native device session observation unavailable', 'Native device source stale', 'Native slice traffic binding uncommissioned', 'Native spatial gNB changed during device observation', 'Native spatial gNB incarnation or profile differs from frozen context', 'Native subscriber commissioning unavailable', 'Owned empty population still has native residuals', 'Population complete attributed kernel inventory unavailable', 'Population departing member lacks original native binding proof', 'Population generation changed during departure observation', 'Population inventory authority changed', 'Population launch authority changed', 'Population native absence source unavailable', 'Population native census changed during departure observation', 'Population native kernel prelaunch source unavailable', 'Population native prelaunch census changed', 'Population native prelaunch source unavailable', 'Population observation contains foreign devices', 'Population observation lacks current journal authority', 'Population subscriber pool not commissioned', 'Population subset contains an unowned device', 'not_configured: matching isolated UERANSIM RAN proof required', 'not_configured: native device census and DN endpoints required', 'not_configured: native device driver/profile vendor mismatch'])



REASONS=REASONS | frozenset(['Exact native serving gNB identities required', 'FreeRAN AMF registration source unavailable', 'FreeRAN SMF census changed during observation', 'FreeRAN allocation changed during native observation', 'FreeRAN complete native census scope unavailable', 'FreeRAN complete native kernel evidence unavailable', 'FreeRAN complete unique native device/PDU coverage required', 'FreeRAN current AMF registration missing or ambiguous', 'FreeRAN device RAN/profile vendor mismatch', 'FreeRAN device generation unavailable', 'FreeRAN device requires commissioned geographic binding', 'FreeRAN device subset is not owned', 'FreeRAN exact commissioned serving gNB unavailable', 'FreeRAN exact native TUN/IP binding unavailable', 'FreeRAN exact native single-PDU census required', 'FreeRAN exact single-PDU commissioned profile required', 'FreeRAN gNB incarnation or contexts changed during observation', 'FreeRAN gNB opening fence differs between devices', 'FreeRAN installed PFCP/FAR/serving-gNB evidence mismatch', 'FreeRAN multiple PDU device unsupported', 'FreeRAN native PDU differs from commissioned launch demand', 'FreeRAN native UE process changed during observation', 'FreeRAN native attachment, vendor, UID or profile differs', 'FreeRAN native census identity is incomplete', 'FreeRAN native census session identity is duplicated', 'FreeRAN native device observation exceeded freshness deadline', 'FreeRAN native device observation exceeds 100-device scope', 'FreeRAN native device population missing', 'FreeRAN native gNB interface incarnation changed', 'FreeRAN native probe deadline', 'FreeRAN native probe failed, oversized or late', 'FreeRAN native probe frame incomplete or oversized', 'FreeRAN native probe frame missing or reordered', 'FreeRAN native single-UE process incarnation differs', 'FreeRAN selected native UPF is not commissioned', 'FreeRAN subscriber commissioning unavailable', 'Invalid FreeRAN native probe argv', 'Invalid FreeRAN native probe batch', 'Native FreeRAN gNB interface read failed', 'Native connectivity endpoint binding is ambiguous', 'Native connectivity endpoint has no commissioned UPF binding', 'Serving gNB is not in the commissioned city registry', 'Unexpected FreeRAN native probe frame suffix', 'Unique commissioned FreeRAN device gNB missing'])



import os
import re

def _consistency_valid(value):
    if not isinstance(value,dict):return False
    if value.get('kind')=='registry_revision':
        return (set(value)=={'kind','opening_hash','closing_hash','changed_paths'}
            and all(isinstance(value[k],str) and re.fullmatch('[0-9a-f]{64}',value[k]) for k in ('opening_hash','closing_hash'))
            and isinstance(value['changed_paths'],list) and len(value['changed_paths'])<=32
            and all(isinstance(p,str) and len(p)<=240 and re.fullmatch(r'root(?:\.[a-z_]+|\[[0-9]+\])*',p)
                for p in value['changed_paths']))
    if value.get('kind')=='kernel_census':
        counts=('expected_count','actual_count','missing_count','extra_count','residual_count')
        return (set(value)=={'kind','expected_hash','actual_hash',*counts}
            and all(isinstance(value[k],str) and re.fullmatch('[0-9a-f]{64}',value[k]) for k in ('expected_hash','actual_hash'))
            and all(type(value[k]) is int and 0<=value[k]<=4096 for k in counts))
    return False


def capture_native_failure(sink,stage,error):
    if not callable(sink):return
    try:
        message=str(error)
        status=getattr(error,'code',None)
        sites=[];backend_site=None
        trace=error.__traceback__
        while trace is not None:
            code=trace.tb_frame.f_code
            site=dict(file=os.path.basename(code.co_filename)[:100],function=code.co_name[:100],line=trace.tb_lineno)
            sites.append(site)
            if str(trace.tb_frame.f_globals.get('__name__','')).startswith('backend.'):
                backend_site=site
            trace=trace.tb_next
        bounded=[]
        for site in ([backend_site] if backend_site is not None else [])+sites[-2:]:
            if site not in bounded:bounded.append(site)
        event=dict(source_sites=bounded,schema='cityverse.private-native-read-failure/v1',stage=stage,
            exception_class=type(error).__name__[:120],exception_module=type(error).__module__[:120],
            reason=message if message in REASONS|CONSISTENCY_REASONS else 'unclassified',
            http_status=status if type(status) is int and 100<=status<=599 else None)
        details=getattr(error,'native_consistency',None)
        if _consistency_valid(details):event['consistency']=details
        sink(event)
    except Exception:
        pass # Diagnostics must never replace the original read failure.
