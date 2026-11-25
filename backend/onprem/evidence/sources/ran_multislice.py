"""Canonical native S-NSSAI representation for the commissioned RAN reader."""
import re


def slice_set(rows):
    if type(rows) is not list or not 1 <= len(rows) <= 1024:
        raise ValueError('complete S-NSSAI list required')
    result = []
    for row in rows:
        if (type(row) is not dict or set(row) != {'sst', 'sd'}
                or type(row['sst']) is not str or not re.fullmatch(r'(?:0|[1-9][0-9]{0,2})', row['sst'])
                or int(row['sst']) > 255 or type(row['sd']) is not str
                or not re.fullmatch(r'[0-9a-f]{6}', row['sd'])):
            raise ValueError('native S-NSSAI representation unsupported')
        result.append((row['sst'], row['sd']))
    if len(result) != len(set(result)):
        raise ValueError('duplicate native S-NSSAI')
    return set(result)


