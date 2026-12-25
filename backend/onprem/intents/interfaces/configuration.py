"""Read Intent configuration without constructing adapters or services."""
import json
import os
from pathlib import Path

from backend.onprem.core.errors import ContractError


def load_configuration(environ=None):
    env = os.environ if environ is None else environ
    name = env.get('CITYVERSE_INTENT_CONFIG_FILE')
    if not name:
        return {}
    path = Path(name)
    if not path.is_absolute() or path.is_symlink():
        raise ContractError('invalid_intent_configuration_path')
    with path.open('rb') as stream:
        raw = stream.read(1_048_577)
    if len(raw) > 1_048_576:
        raise ContractError('intent_configuration_size_exceeded')
    value = json.loads(raw)
    if not isinstance(value, dict) or value.get('schema') != 'cityverse.intent-configuration/v1':
        raise ContractError('invalid_intent_configuration_schema')
    capacity = value.get("capacity_bps")
    if capacity is not None and (type(capacity) is not int or not 0 < capacity <= 2**53 - 1):
        raise ContractError('invalid_intent_capacity')
    return value
