"""Validate resident allocation and derive replacement manifests for its handoffs."""
from __future__ import annotations
from dataclasses import asdict
from dataclasses import dataclass
import json
import re


class PopulationError(ValueError):
    def __init__(self, code, detail=''):
        self.code = code
        super().__init__(detail or code)


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.:/-]{0,199}', value):
        raise PopulationError('POPULATION_INVALID_IDENTITY')
    return value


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


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)
