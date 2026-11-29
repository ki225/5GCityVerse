from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS
from backend.onprem.domain.intents.admission_contracts import (
    AdmissionRequestNotSent,
    NativeSessionAdmissionBinding,
    NativeAdmissionState,
    AdmissionBlocked,
    AdmissionIdentity,
    PendingAdmission,
    AdmissionInstallation,
)
from dataclasses import asdict, dataclass
import time
from typing import Protocol
from backend.onprem.domain.intents.contracts import SessionKey, finite, required


@dataclass(frozen=True)
class AdmissionBindingBatch:
    expected_count: 'int'
    bindings: 'tuple[NativeSessionAdmissionBinding,...]'
    pending_nonces: 'tuple[str,...]'

    @property
    def complete(self):
        return not self.pending_nonces and len(self.bindings)==self.expected_count

    @property
    def session_keys(self):
        return tuple(b.session_key for b in self.bindings)


@dataclass(frozen=True)
class PreparedSessionAdmissions:
    traffic_request_id: 'str'
    reservation_id: 'str'
    reservation_version: 'str'
    installations: 'tuple[AdmissionInstallation,...]'
    selection_required: 'bool' = True
    source: 'str' = 'native-ue-reservation/v1'
    held_ue_allocation: 'dict | None' = None
    pretraffic_plan: 'dict | None' = None
    selected_identities: 'tuple[str,...]' = ()

    def __post_init__(self):
        required(self.traffic_request_id,'traffic_request_id')
        object.__setattr__(self,'installations',tuple(self.installations))
        object.__setattr__(self,'selected_identities',tuple(self.selected_identities))
        if type(self.selection_required) is not bool:
            raise AdmissionBlocked('selection_required must be boolean')
        if self.selection_required:
            required(self.reservation_id,'reservation_id')
            required(self.reservation_version,'reservation_version')
            if self.source!='native-ue-reservation/v1' or not self.installations:
                raise AdmissionBlocked('Native UE reservation and installed admissions required')
            ids=[(h.admission.identity.network_scope,h.admission.identity.supi,h.admission.identity.pdu_session_id) for h in self.installations]
            if len(set(ids))!=len(ids) or len({h.admission.identity.nonce for h in self.installations})!=len(ids):
                raise AdmissionBlocked('Ambiguous reserved session cohort')
        elif self.installations:
            raise AdmissionBlocked('Unexpected admissions for not-required selection')
        if self.held_ue_allocation is not None:
            from backend.onprem.domain.intents.device_contracts import HeldUEAllocation
            held=HeldUEAllocation.from_dict(self.held_ue_allocation)
            whole={AdmissionIdentity(held.network_scope,r.supi,r.pdu_session_id,r.nonce).token for r in held.allocation}
            installed={h.admission.identity.token for h in self.installations}
            selected=set(self.selected_identities)
            if (held.reservation_id!=self.reservation_id or held.version!=self.reservation_version
                    or (self.selection_required and (not selected or not selected<=whole or selected!=installed))
                    or (not self.selection_required and (selected or installed))):
                raise AdmissionBlocked('Held reservation differs from installed selections')

    def validate(self,intent,operation_id,traffic_request_id,now):
        if self.traffic_request_id!=traffic_request_id:
            raise AdmissionBlocked('UE reservation traffic request mismatch')
        for handle in self.installations:
            admission=handle.admission
            if (admission.owner_id!=intent.intent_id or handle.operation_id!=operation_id
                    or not admission.active(now) or admission.valid_from<intent.valid_from
                    or admission.valid_until>intent.valid_until):
                raise AdmissionBlocked('UE reservation owner/operation/validity mismatch')

    to_dict = asdict

    @classmethod
    def from_dict(cls,value):
        values=dict(value)
        values['installations']=tuple(AdmissionInstallation.from_dict(h) for h in values.get('installations',()))
        return cls(**values)


class AdmissionApi(Protocol):
    def inspect(self,nonce: 'str') -> 'NativeAdmissionState | None': ...
    def register(self,admission: 'PendingAdmission',operation_id: 'str',expected_version: 'str') -> 'NativeAdmissionState': ...
    def release(self,nonce: 'str',owner_id: 'str',operation_id: 'str',expected_version: 'str') -> 'NativeAdmissionState': ...


class PendingAdmissionCoordinator:
    """Native SMF owns CAS and creation hooks; Python verifies immutable lineage."""
    def __init__(self,api: 'AdmissionApi',*,clock=time.time,maximum_read_age_seconds=EVIDENCE_MAX_AGE_SECONDS,cleanup_authority=None):
        self.api,self.clock=api,clock
        self.cleanup_authority=cleanup_authority
        self.maximum_read_age_seconds=finite(maximum_read_age_seconds,'maximum read age',.001)

    def _verify_state_identity(self,admission,state):
        if not isinstance(state,NativeAdmissionState):
            raise AdmissionBlocked('Typed native admission proof required')
        if (state.identity != admission.identity or state.owner_id != admission.owner_id
                or state.target_upf_id != admission.target_upf_id
                or state.valid_from != admission.valid_from or state.valid_until != admission.valid_until):
            raise AdmissionBlocked('Native admission identity/owner/policy mismatch')

    def _verify_state(self,admission,state):
        self._verify_state_identity(admission,state)
        if not 0 <= self.clock()-state.observed_at <= self.maximum_read_age_seconds:
            raise AdmissionBlocked('Native admission proof stale')

    def for_current_capture(self,capture,*,run_identity):
        """One server operation; its source closes before any native send."""
        from backend.onprem.runtime.sources.services import CurrentSessionCapture
        if type(capture) is not CurrentSessionCapture:
            raise AdmissionBlocked('Live current session capture required')
        capture.assert_current(run_identity=run_identity)
        return _CurrentPendingAdmissionCoordinator(self,lambda: (capture,run_identity),revoke=capture.revoke)

    def for_current_operation(self,capture_factory):
        """Create/consume the actual source on the native operation's worker."""
        if not callable(capture_factory):
            raise AdmissionBlocked('Server current capture factory required')
        def opening():
            from backend.onprem.runtime.sources.services import CurrentSessionCapture
            capture=capture_factory()
            if type(capture) is not CurrentSessionCapture:
                raise AdmissionBlocked('Live current session capture required')
            return capture,capture._run.identity
        return _CurrentPendingAdmissionCoordinator(self,opening)

    def install(self,admission,operation_id,expected_version='absent'):
        if not admission.active(self.clock()):
            raise AdmissionBlocked('Admission not active or expired')
        existing=self.api.inspect(admission.identity.nonce)
        if existing is None:
            if expected_version != 'absent':
                raise AdmissionBlocked('Admission CAS mismatch')
        else:
            self._verify_state(admission,existing)
            if existing.version != expected_version:
                raise AdmissionBlocked('Admission CAS mismatch')
            if existing.status != 'registered':
                raise AdmissionBlocked('Consumed/expired nonce cannot be reinstalled')
            if existing.operation_id != operation_id:
                raise AdmissionBlocked('Admission belongs to another operation')
        state=self.api.register(admission,operation_id,expected_version)
        self._verify_state(admission,state)
        if state.operation_id != operation_id or state.status not in {'registered','selected','bound'}:
            raise AdmissionBlocked('Native registration not confirmed')
        # A creation race may already return bound; preserve original installation revision.
        version=state.installation_version
        installation=AdmissionInstallation(admission,operation_id,version,state.registered_at,state.boot_epoch)
        if state.status == 'bound':
            self._binding(installation,state)
        return installation

    def recover_installation(self,admission,operation_id,expected_boot_epoch=None):
        """Read back an uncertain registration; never resubmit or consume a nonce."""
        state=self.api.inspect(admission.identity.nonce)
        if state is None:
            raise AdmissionBlocked('Native admission registration not observed')
        self._verify_state(admission,state)
        if state.operation_id!=operation_id or state.status not in {'registered','selected','bound'}:
            raise AdmissionBlocked('Native admission recovery lineage/status mismatch')
        if expected_boot_epoch and state.boot_epoch!=expected_boot_epoch:
            raise AdmissionBlocked('Native admission recovery boot mismatch')
        handle=AdmissionInstallation(admission,operation_id,state.installation_version,state.registered_at,state.boot_epoch)
        if state.status=='bound':
            self._binding(handle,state)
        return handle

    def recover_for_release(self,admission,operation_id,expected_boot_epoch=None):
        """Read-only recovery of an owned unknown registration for cleanup.

        Expired/cancelled state grants no new admission or session authority.
        It only supplies immutable lineage needed to close the original nonce.
        """
        state=self.api.inspect(admission.identity.nonce)
        if state is None:raise AdmissionBlocked('Native admission cleanup registration not observed')
        self._verify_state(admission,state)
        if (state.operation_id!=operation_id
                or state.status not in {'registered','selected','bound','expired','cancelled'}
                or expected_boot_epoch and state.boot_epoch!=expected_boot_epoch):
            raise AdmissionBlocked('Native admission cleanup recovery lineage mismatch')
        handle=AdmissionInstallation(admission,operation_id,state.installation_version,state.registered_at,state.boot_epoch)
        if state.status=='bound':self._binding(handle,state)
        return handle

    def _binding(self,installation,state):
        admission=installation.admission
        self._verify_state(admission,state)
        if state.boot_epoch != installation.native_boot_epoch or state.operation_id != installation.operation_id:
            raise AdmissionBlocked('SMF boot/operation lineage changed')
        if state.registered_at != installation.native_registered_at:
            raise AdmissionBlocked('Native registration lineage changed')
        if state.status != 'bound':
            return None
        binding=state.binding
        if binding.established_epoch != binding.sm_context_ref:
            raise AdmissionBlocked('Native session incarnation/ref mismatch')
        if binding.installation_version != installation.native_version or state.installation_version!=installation.native_version:
            raise AdmissionBlocked('Binding installation version mismatch')
        if (binding.upf_id != admission.target_upf_id or
                not max(admission.valid_from,installation.native_registered_at) <= binding.created_at < admission.valid_until
                or binding.created_at > state.observed_at):
            raise AdmissionBlocked('Not a new session created under this admission')
        expected=SessionKey(admission.identity.network_scope,admission.identity.supi,admission.identity.pdu_session_id,binding.established_epoch)
        if binding.session_key != expected.token:
            raise AdmissionBlocked('Native session binding identity mismatch')
        return binding

    def read_binding(self,installation):
        state=self.api.inspect(installation.admission.identity.nonce)
        if state is None:
            raise AdmissionBlocked('Native admission disappeared; recovery required')
        return self._binding(installation,state)

    def read_bindings(self,installations):
        if len({p.admission.identity.token for p in installations})!=len(installations):
            raise AdmissionBlocked('Duplicate admission installation')
        bindings,pending=[],[]
        for installation in installations:
            bound=self.read_binding(installation)
            if bound is None:
                pending.append(installation.admission.identity.nonce)
            else:
                bindings.append(bound)
        return AdmissionBindingBatch(len(installations),tuple(bindings),tuple(pending))

    def release(self,installation,expected_version):
        current=self.api.inspect(installation.admission.identity.nonce)
        if current is None:
            raise AdmissionBlocked('Native admission disappeared; recovery required')
        self._verify_state(installation.admission,current)
        if current.version != expected_version or current.boot_epoch != installation.native_boot_epoch:
            raise AdmissionBlocked('Admission release CAS/boot mismatch')
        if current.operation_id!=installation.operation_id or current.registered_at!=installation.native_registered_at:
            raise AdmissionBlocked('Admission release lineage changed')
        if current.status=='cancelled':
            if self.cleanup_authority is not None:
                self.cleanup_authority.confirm_cancelled(installation,current)
            return current
        permit=(self.cleanup_authority.before_release(installation,current)
                if self.cleanup_authority is not None else None)
        try:
            state=self.api.release(current.identity.nonce,current.owner_id,installation.operation_id,expected_version)
        except AdmissionRequestNotSent:
            if self.cleanup_authority is not None:self.cleanup_authority.mark_not_sent(permit)
            raise
        except BaseException:
            if self.cleanup_authority is not None:self.cleanup_authority.mark_unknown(permit)
            raise
        self._verify_state(installation.admission,state)
        if state.status != 'cancelled':
            if self.cleanup_authority is not None:self.cleanup_authority.mark_unknown(permit)
            raise AdmissionBlocked('Admission cancellation not confirmed')
        if self.cleanup_authority is not None:self.cleanup_authority.confirm_cancelled(installation,state)
        # Cancellation only stops future selection. It never migrates/releases a PDU session.
        return state


class _CurrentPendingAdmissionCoordinator(PendingAdmissionCoordinator):
    """Single operation over a closed current source, not a durable grant.

    Closing precedes inspect/register/release. Subsequent API results are real
    reads of the original nonce and retain the base identity/CAS/boot checks;
    own writes are never compared against the old source as if it were current.
    """
    def __init__(self,base,capture_factory,*,revoke=None):
        super().__init__(base.api,clock=base.clock,
            maximum_read_age_seconds=base.maximum_read_age_seconds,
            cleanup_authority=base.cleanup_authority)
        self._capture_factory=capture_factory
        self._revoke_opening=revoke
        self._deadline=None
        self._used,self._inside=False,False
        self._qualified,self._revoked=False,False
        self._owner_thread=None

    def revoke(self):
        self._revoked=True
        if self._revoke_opening is not None:
            self._revoke_opening()

    def _qualify_current_source(self):
        """Close the real source before this operation changes its own journals."""
        if self._used or self._revoked or self._qualified:
            raise AdmissionBlocked('Current admission source already consumed')
        from backend.onprem.runtime.sources.services import CurrentSessionCapture
        capture,run_identity=self._capture_factory()
        if type(capture) is not CurrentSessionCapture:
            raise AdmissionBlocked('Live current session capture required')
        self._deadline=capture._run.deadline
        try:
            capture.close(run_identity=run_identity)
        finally:
            capture.revoke()
        self._qualified=True
        from threading import get_ident
        self._owner_thread=get_ident()
        self._capture_factory=None
        self._revoke_opening=None

    def _execute_current(self,method,*args,**kwargs):
        from threading import get_ident
        if self._owner_thread is not None and self._owner_thread != get_ident():
            raise AdmissionBlocked('Current admission operation cannot move across worker threads')
        if self._inside:
            return method(*args,**kwargs)
        if self._used or self._revoked:
            raise AdmissionBlocked('Current admission operation already consumed')
        if not self._qualified:
            self._qualify_current_source()
        self._used=True
        if self.clock() >= self._deadline:
            raise AdmissionBlocked('Current admission operation deadline expired')
        from backend.onprem.runtime.scenarios.engine import NativeDeadline,deadline_scope
        with deadline_scope(NativeDeadline.at(self._deadline,clock=self.clock)):
            self._inside=True
            try:
                return method(*args,**kwargs)
            finally:
                self._inside=False

    def _verify_state(self,admission,state):
        import math
        if not self._inside or self.clock() >= self._deadline:
            raise AdmissionBlocked('Current admission operation is not active')
        self._verify_state_identity(admission,state)
        if (type(state.observed_at) not in (int,float)
                or not math.isfinite(state.observed_at) or state.observed_at > self.clock()):
            raise AdmissionBlocked('Native admission proof clock invalid')

    def install(self,*args,**kwargs):
        return self._execute_current(super().install,*args,**kwargs)

    def recover_installation(self,*args,**kwargs):
        return self._execute_current(super().recover_installation,*args,**kwargs)

    def recover_for_release(self,*args,**kwargs):
        return self._execute_current(super().recover_for_release,*args,**kwargs)

    def read_binding(self,*args,**kwargs):
        return self._execute_current(super().read_binding,*args,**kwargs)

    def read_bindings(self,*args,**kwargs):
        return self._execute_current(super().read_bindings,*args,**kwargs)

    def release(self,*args,**kwargs):
        return self._execute_current(super().release,*args,**kwargs)

    def inspect_owned(self,installation):
        def inspect():
            state=self.api.inspect(installation.admission.identity.nonce)
            if state is None:
                raise AdmissionBlocked('Native admission disappeared; recovery required')
            self._binding(installation,state)
            return state
        return self._execute_current(inspect)
