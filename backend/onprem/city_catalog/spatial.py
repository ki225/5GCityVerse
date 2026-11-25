"""Metre geometry and read-only historical display-ID parsing."""
from copy import deepcopy
import math
import re



def bounds(coordinates):
    if (type(coordinates) is not dict or coordinates.get('unit') != 'm'
            or coordinates.get('system') != 'local-cartesian'
            or coordinates.get('displayBounds') != 'same-as-city-bounds'):
        raise ValueError('Explicit local-cartesian metre coordinates required')
    value = coordinates.get('bounds')
    if (type(value) is not dict or set(value) != {'xMin', 'xMax', 'yMin', 'yMax'}
            or any(type(v) not in (int, float) or not math.isfinite(v) for v in value.values())
            or not value['xMin'] < value['xMax'] or not value['yMin'] < value['yMax']):
        raise ValueError('Explicit finite city bounds required')
    return value


def position(value, coordinates):
    b = bounds(coordinates)
    if (type(value) is not dict or set(value) != {'x', 'y'}
            or any(type(v) not in (int, float) or not math.isfinite(v) for v in value.values())
            or not b['xMin'] <= value['x'] <= b['xMax'] or not b['yMin'] <= value['y'] <= b['yMax']):
        raise ValueError('Position must lie within the configured metre bounds')
    return deepcopy(value)




def parse_topology_revision(value):
    """Public decimal ID -> private SQLite-compatible ordinal, never a digest."""
    if type(value) is not str or not re.fullmatch(r'[1-9][0-9]{0,18}', value) or int(value) > 9223372036854775807:
        raise ValueError('topologyRevision requires a canonical positive decimal string within signed 64-bit range')
    return int(value)


