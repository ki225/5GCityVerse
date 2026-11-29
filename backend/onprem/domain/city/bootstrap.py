"""Commissioned city resources and subscriber identities."""
from dataclasses import dataclass
import json
from backend.onprem.domain.city.profiles import ProfileRecord
from backend.onprem.domain.city.population import CityResident
from backend.onprem.domain.evidence.registration import RegistrationOnlyProfile


@dataclass(frozen=True)
class ResidentBinding:
    ue_id: str
    device_id: str
    supi: str
    credential_ref: str
    network_scope: str
    credential_group: int
    access_service_id: str
    native_access_slice: str
    service_ids: tuple[str, ...]

    def resident(self):
        return CityResident(self.ue_id, self.device_id, self.supi, self.credential_group,
                            self.network_scope, subscription_ref=self.credential_ref,
                            service_ids=self.service_ids)

@dataclass(frozen=True)
class BootstrapCommission:
    city: object
    compiled_json: bytes
    registration: RegistrationOnlyProfile | None
    bindings: tuple[ResidentBinding, ...]
    context: str
    namespace: str
    init_image: str
    digest: str
    source_profiles: tuple[ProfileRecord, ...] = ()

    @property
    def compiled(self):
        return json.loads(self.compiled_json)

    @property
    def count(self):
        return self.city.definition.ues.count
