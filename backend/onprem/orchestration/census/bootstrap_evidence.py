"""Define the observation ports and timing requirements for a bootstrap census."""
from backend.onprem.core.errors import EvidenceIntegrityFault
from dataclasses import dataclass


@dataclass(frozen=True)
class BootstrapPorts:
    """Installed by trusted application composition, never chosen by HTTP input.

    prepare_infrastructure must preserve ready targets and own its existing
    capacity/operation journal. final_mutation_guard is the native last fence.
    None means unavailable, not a healthy stub or implicit adapter selection.
    """
    read_census: object
    prepare_infrastructure: object
    artifact_admission: object
    final_mutation_guard: object
    ownership_guard: object
    required_workloads: object = None
    observation_mapping: object = None
    accounting_policy: object = None
    infrastructure_binding: object = None
    adopt_population: object = None
    dispatch_registration: object = None
    registration_placement: object = None
    reconcile_registration: object = None
    recover_registration: object = None
    infrastructure_resource_timeout_ms: int | None = None
    continue_infrastructure: object = None
    infrastructure_operation_id: object = None
    validate_infrastructure_resume: object = None
    bootstrap_phase: str = 'full'
    observation_operation_timeout_ms: int | None = None

    def validate_read(self, commission):
        """Observation does not require permission/capability to mutate."""
        if self.bootstrap_phase not in ('full', 'core-infrastructure'):
            raise EvidenceIntegrityFault('Explicit bootstrap phase is invalid')
        if (self.observation_operation_timeout_ms is not None
                and (type(self.observation_operation_timeout_ms) is not int
                     or self.observation_operation_timeout_ms <= 0
                     or self.observation_operation_timeout_ms != commission.observation_operation_timeout_ms)):
            raise EvidenceIntegrityFault('Observation operation timeout differs from composed source')
        if not all(callable(p) for p in (self.read_census, self.ownership_guard)):
            raise EvidenceIntegrityFault('Trusted bootstrap census and ownership read ports not commissioned')

    def validate(self, commission):
        self.validate_read(commission)
        if type(self.infrastructure_resource_timeout_ms) is not int or self.infrastructure_resource_timeout_ms <= 0:
            raise EvidenceIntegrityFault('Explicit infrastructure resource timeout not commissioned')
        required = (self.read_census, self.prepare_infrastructure, self.ownership_guard, self.infrastructure_binding)
        if commission.count and self.bootstrap_phase == 'full':
            required += (self.artifact_admission, self.final_mutation_guard)
        if not all(callable(p) for p in required):
            raise EvidenceIntegrityFault('Trusted bootstrap census, infrastructure, artifact and ownership ports not commissioned')
