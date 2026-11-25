"""Fixed statement identities; never accept SQL from callers."""
from enum import Enum


class Statement(Enum):
    """Only storage-defined immutable statement members may cross this port."""


def execute(connection, statement, *parameters, **options):
    if not isinstance(statement, Statement) or not type(statement).__module__.startswith('backend.onprem.storage.'):
        raise TypeError('A storage-defined fixed statement is required')
    method, sql = statement.value
    return getattr(connection, method)(sql, *parameters, **options)
