"""Read and validate values from the commissioned compiler configuration."""
from copy import deepcopy
from backend.onprem.core.struct_digest import digest
from backend.onprem.core.errors import EvidenceUnavailable
import json
import os
from pathlib import Path


def service_profile_catalog():
    path = Path(__file__).resolve().parents[3] / 'shared/service-profiles.json'
    return json.loads(path.read_text(encoding='utf-8'))


ENVIRONMENT_KEY = "CITYVERSE_ONPREM_QOS_OBJECTIVES_FILE"


def read_qos_objectives(environ=None):
    filename = (os.environ if environ is None else environ).get(ENVIRONMENT_KEY)
    if filename is None:
        return None
    path = Path(filename)
    if not path.is_absolute() or path.is_symlink() or not path.is_file():
        raise ValueError("Trusted QoS objectives require an existing absolute file")
    with path.open("rb") as stream:
        raw = stream.read(65537)
    if len(raw) > 65536:
        raise ValueError("Trusted QoS objectives exceed size bound")
    return json.loads(raw)


def compiled_values(supplied=None):
    from infrastructure.onprem.city_compiler.authority import from_environment
    try:
        values, _ = from_environment()
        if supplied is not None and digest(supplied) != digest(values):
            raise ValueError('supplied values differ from external compiler authority')
        return deepcopy(values)
    except (ValueError, TypeError, KeyError, OSError) as exc:
        raise EvidenceUnavailable('not_configured:validated_metre_city_authority_required') from exc

import re


def memory_bytes(amount):
    value = amount.get("memoryBytes")
    if type(value) is not str or re.fullmatch(r"0|[1-9][0-9]*", value) is None:
        raise ValueError("compiled memoryBytes must be a canonical nonnegative decimal string")
    return int(value)
