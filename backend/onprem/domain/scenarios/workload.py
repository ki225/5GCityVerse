"""Compile offered workloads and freeze their detached execution settings."""
from __future__ import annotations


QOS_MAX_KBPS = 400_000  # Public limit: 100 participants, at most 4,000 each.
