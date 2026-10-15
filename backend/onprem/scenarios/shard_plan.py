"""One deterministic SUPI partition shared by traffic and durable replay."""
from __future__ import annotations

import math


def shard_supis(rows):
    if not rows or len(rows) > 500:
        raise ValueError("Shard population must contain 1..500 unique owned UEs")
    pods, seen = {}, set()
    for row in rows:
        uid, supi = row.get("podUid"), row.get("supi")
        if (not isinstance(uid, str) or not uid or not isinstance(supi, str)
                or not supi or supi in seen):
            raise ValueError("Shard population requires unique SUPIs and exact Pod ownership")
        seen.add(supi)
        pods.setdefault(uid, []).append(supi)
    # Retain the existing efficient 2x50 partition; all other layouts are valid.
    paired = len(rows) == 100 and len(pods) == 2 and all(len(p) == 50 for p in pods.values())
    count = 5 if paired else min(10, math.ceil(len(rows) / 10))
    buckets = [[] for _ in range(count)]
    cursor = 0
    for uid in sorted(pods):
        for offset, supi in enumerate(sorted(pods[uid])):
            buckets[(cursor + offset) % count].append(supi)
        cursor = (cursor + len(pods[uid])) % count
    return tuple(frozenset(bucket) for bucket in buckets)
