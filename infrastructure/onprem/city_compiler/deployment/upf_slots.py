"""Expand runtime ``upfSlots`` into per-slot declarations (addresses, pool, resources).

Slots are not workloads: they are templates the backend instantiates at run time,
so every rule here is a static check on the declaration.
"""
from copy import deepcopy
import ipaddress

from .resources import cpu, memory

# i-th slot (from 0): N3/N6 host .{11+i}, N4 host .{22+i}, UE pool 10.101.{64+i}.0/24, after the static /18 reserved for a 1,000-UE city.
N3_N6_FIRST_HOST = 11
# Hosts on the N3/N6 subnets that are already taken: .1 gateway, .10 shared UPF, .20 the application
# endpoint the backend traffic workers hard-code (172.22.61.20). Slots take consecutive hosts from .11,
# so the limit is simply the count that stays below the first reserved host above .11 (.20).
RESERVED_N3_N6_HOSTS = (1, 10, 20)
MAX_UPF_SLOTS = min(h for h in RESERVED_N3_N6_HOSTS if h > N3_N6_FIRST_HOST) - N3_N6_FIRST_HOST  # 9
N4_FIRST_HOST = 22
POOL_PREFIX = "10.101"
SMF_N4_ADDRESS = "172.22.4.10"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def compile_upf_slots(slots, *, sites, service_pools, shared, gnb_n3_hosts, central, default_capacity_mbps=None):
    """Return the ordered ``city.upfSlots`` list; ValueError on any violated rule.

    sites: compiled city.sites; service_pools: iterable of CIDR strings; shared: the compiled
    bootstrap.upf transport/resources; gnb_n3_hosts: host numbers used by deployed gNBs.
    """
    if not slots:
        return []
    n4_prefix = shared["n4Address"].rsplit(".", 1)[0]
    subnets = [ipaddress.ip_network(f"{shared[key]}.0/24") for key in ("n3Subnet", "n6Subnet")]
    subnets.append(ipaddress.ip_network(f"{n4_prefix}.0/24"))
    require(len(slots) <= MAX_UPF_SLOTS, f"at most {MAX_UPF_SLOTS} upfSlots fit below the reserved N3/N6 hosts")
    taken = {shared["n4Address"], SMF_N4_ADDRESS}
    taken.update(f"{shared[key]}.{host}" for key in ("n3Subnet", "n6Subnet") for host in RESERVED_N3_N6_HOSTS)
    taken.update(f"{shared['n3Subnet']}.{host}" for host in gnb_n3_hosts)
    pools = [(f"service pool {value}", ipaddress.ip_network(value)) for value in service_pools]
    pools.extend(("N3/N4/N6 subnet " + str(net), net) for net in subnets)
    requests = shared["resources"]["requests"]
    per_site = {}
    result = []
    for index, slot in enumerate(slots):
        site = sites.get(slot.site)
        require(site is not None, f"upfSlots {slot.id}: site {slot.site} is not a declared infrastructure site")
        per_site[slot.site] = per_site.get(slot.site, 0) + 1
        budget = site["admissionBudget"]
        baseline = 1 if slot.site == central else 0  # the shared UPF occupies one central instance
        require(per_site[slot.site] + baseline <= budget["maxUpfInstances"],
                f"upfSlots {slot.id}: site {slot.site} allows {budget['maxUpfInstances']} UPF instances")
        require(cpu(requests["cpu"]) <= budget["cpuMillicores"] and memory(requests["memory"]) <= int(budget["memoryBytes"]),
                f"upfSlots {slot.id}: UPF requests exceed the {slot.site} admission budget")
        n3_host, n6_host, n4_host = N3_N6_FIRST_HOST + index, N3_N6_FIRST_HOST + index, N4_FIRST_HOST + index
        row = {"id": slot.id, "site": slot.site, "tier": site["tier"],
               "n3Ip": f"{shared['n3Subnet']}.{n3_host}", "n4Ip": f"{n4_prefix}.{n4_host}",
               "n6Ip": f"{shared['n6Subnet']}.{n6_host}", "uePool": f"{POOL_PREFIX}.{64 + index}.0/24",
               "resources": deepcopy(shared["resources"])}
        capacity = slot.capacity_mbps if slot.capacity_mbps is not None else default_capacity_mbps
        if capacity:
            row["capacityMbps"] = capacity
        for key in ("n3Ip", "n4Ip", "n6Ip"):
            require(row[key] not in taken, f"upfSlots {slot.id}: address {row[key]} collides with a reserved or earlier address")
            taken.add(row[key])
        pool = ipaddress.ip_network(row["uePool"])
        for name, other in pools:
            require(not pool.overlaps(other), f"upfSlots {slot.id}: uePool {row['uePool']} overlaps {name}")
        pools.append((f"slot {slot.id} uePool", pool))
        result.append(row)
    return result
