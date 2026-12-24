"""Strict, read-only pairing of independent runs, never individual measurement windows."""
import hashlib
import json
from collections import Counter, defaultdict
from itertools import combinations


def digest(value):
    return hashlib.sha256(json.dumps(value, allow_nan=False, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def matched(rows, policies):
    """Set exclusion reasons on the report rows only. Never infer a seed from a repetition or ordering index."""
    blocks = defaultdict(dict)
    identities = Counter(row.get("run") for row in rows)
    for row in rows:
        if row.get("excluded"):
            continue
        if not row.get("run") or identities[row["run"]] != 1:
            row["excluded"] = "missing_or_duplicate_run"
        elif row.get("policy") not in policies:
            row["excluded"] = "unknown_policy"
        elif not all(isinstance(row.get(k), str) and row[k].strip() for k in ("load", "workload")):
            row["excluded"] = "missing_scenario"
        elif type(row.get("rep")) is not int or row["rep"] < 1:
            row["excluded"] = "missing_repetition"
        elif type(row.get("seed")) is not int:
            row["excluded"] = "missing_seed"
        elif not isinstance(row.get("experimentVersion"), str) or not row["experimentVersion"].strip():
            row["excluded"] = "missing_version"
        else:
            key = tuple(row[k] for k in ("load", "workload", "experimentVersion", "seed", "rep"))
            block = blocks[key]
            policy = row["policy"]
            if policy in block:
                block[policy]["excluded"] = row["excluded"] = "duplicate_policy"
            block[policy] = row
    pairs = []
    for block in blocks.values():
        valid = [block[p] for p in policies if p in block and not block[p].get("excluded")]
        if len(valid) == 1:
            valid[0]["excluded"] = "no_matching_policy"
        pairs.extend(combinations(valid, 2))
    for row in rows:
        row["comparable"] = not row.get("excluded")
    return pairs
