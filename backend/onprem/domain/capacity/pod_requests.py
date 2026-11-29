"""Interpret Pod resource requests and verify their expected changes after a resize."""
from __future__ import annotations
from decimal import Decimal, ROUND_CEILING
import re


def resource_quantity(value, *, cpu=False):
    """Scheduler requests, not usage; retain bytes and round CPU to millicores."""
    match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)([a-zA-Z]*)", str(value))
    if match is None:
        raise ValueError("unsupported_resource_quantity")
    amount, suffix = Decimal(match[1]), match[2]
    factors = {"": 1000, "m": 1, "u": Decimal("0.001"), "n": Decimal("0.000001")} if cpu else {
        "": 1, "Ki": 1024, "Mi": 1024**2, "Gi": 1024**3, "Ti": 1024**4,
        "K": 1000, "M": 1000**2, "G": 1000**3, "T": 1000**4}
    if suffix not in factors:
        raise ValueError("unsupported_resource_quantity")
    return int((amount * factors[suffix]).to_integral_value(rounding=ROUND_CEILING))


def pod_requests(pod):
    """Kubernetes effective container/init/overhead requests, once per Pod UID.

    Omitted requests in a complete native Pod spec mean scheduler zero; missing
    census is rejected by callers. Pod-level resources are not silently ignored.
    """
    from backend.onprem.domain.city.definitions import Resources
    if pod.get("pod_resources"):
        raise ValueError("pod_level_accounting_unsupported")
    def amount(container):
        request = (container.get("resources") or {}).get("requests", {})
        return Resources(resource_quantity(request.get("cpu", "0"), cpu=True),
                         resource_quantity(request.get("memory", "0")))
    regular, sidecars, peak = Resources(0, 0), Resources(0, 0), Resources(0, 0)
    for container in pod["containers"]:
        regular = regular.plus(amount(container))
    for container in pod["init_containers"]:
        request = amount(container)
        if container["restart_policy"] == "Always":
            sidecars = sidecars.plus(request)
            current = sidecars
        else:
            current = sidecars.plus(request)
        peak = Resources(max(peak.cpu_millicores, current.cpu_millicores),
                         max(peak.memory_bytes, current.memory_bytes))
    steady = regular.plus(sidecars)
    overhead = pod["overhead"]
    return Resources(max(steady.cpu_millicores, peak.cpu_millicores) + resource_quantity(overhead.get("cpu", "0"), cpu=True),
                     max(steady.memory_bytes, peak.memory_bytes) + resource_quantity(overhead.get("memory", "0")))


def pod_spec_requests(spec):
    return pod_requests(dict(containers=spec['containers'],
        init_containers=[dict(c, restart_policy=c.get('restartPolicy')) for c in spec.get('initContainers', [])],
        overhead=spec.get('overhead', {}), pod_resources=spec.get('resources')))
