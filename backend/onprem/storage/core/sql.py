"""Define fixed native statements and execute their validated SQL identities."""
from enum import Enum


class Statement(Enum):
    """Only storage-defined immutable statement members may cross this port."""


def execute(connection, statement, *parameters, **options):
    if not isinstance(statement, Statement) or not type(statement).__module__.startswith('backend.onprem.storage.'):
        raise TypeError('A storage-defined fixed statement is required')
    method, sql = statement.value
    return getattr(connection, method)(sql, *parameters, **options)

class Query(Statement):
    APPLICATIONS_675 = ('execute', 'BEGIN IMMEDIATE')
    APPLICATIONS_908 = ('execute', 'SELECT id,value FROM service_route_flows LIMIT 129')
    SAFETY_67 = ('execute', 'BEGIN')
    SAFETY_31 = ('execute', 'SELECT id,record FROM policy_actions')
