"""Read lease-bound echo, RTT and loss evidence for an application probe."""
from __future__ import annotations


PROFILE_FIELDS = {'port', 'count', 'intervalMs', 'responseTimeoutMs', 'lateGraceMs'}
# Retained sampler windows are bounded by packets, not only by window count.


def validate_profile(profile, timeout=10):
    bounds = {'port': (1, 65535), 'count': (2, 1000), 'intervalMs': (5, 200),
              'responseTimeoutMs': (10, 1000), 'lateGraceMs': (0, 1000)}
    if (type(profile) is not dict or set(profile) != PROFILE_FIELDS
            or any(type(profile[k]) is not int or not lo <= profile[k] <= hi
                   for k, (lo, hi) in bounds.items())
            or (profile['count']-1)*profile['intervalMs'] + profile['responseTimeoutMs']
                + profile['lateGraceMs'] >= timeout*1000):
        raise ValueError('Bounded application probe profile required')
    return profile
