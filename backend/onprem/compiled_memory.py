"""Exact memory amounts in the compiled Helm city contract.

Canonical decimal strings avoid IEEE-754 truncation when Helm serializes values.
Portable city profiles continue to use integer bytes; runtime adapter v1 uses MiB.
"""
import re


def memory_bytes(amount):
    value = amount.get("memoryBytes")
    if type(value) is not str or re.fullmatch(r"0|[1-9][0-9]*", value) is None:
        raise ValueError("compiled memoryBytes must be a canonical nonnegative decimal string")
    return int(value)
