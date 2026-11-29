"""Validate intent contracts against the commissioned city and native session profiles."""
from backend.onprem.core.errors import ContractError


from functools import partial
import hashlib
import json
import re


CITY_START_REQUEST_PREFIX = 'city-start-'


def resource_name_match(value, maximum_length):
    if not isinstance(value, str) or not 1 <= len(value) <= maximum_length:
        return None
    return re.fullmatch(r'[a-z0-9][a-z0-9.-]*', value)


def json_digest(value, *, compact, allow_nan=False):
    options = {'separators': (',', ':')} if compact else {}
    return hashlib.sha256(json.dumps(value, sort_keys=True, allow_nan=allow_nan,
        **options).encode()).hexdigest()


compact_json_digest = partial(json_digest, compact=True)


class IntentConflict(ValueError):
    pass


class AttachmentDefinitionError(ContractError):
    def __init__(self, code, detail):
        super().__init__(detail)
        self.code, self.detail = code, detail


def closed(properties):
    return {'type':'object','properties':properties,'required':list(properties),'additionalProperties':False}
