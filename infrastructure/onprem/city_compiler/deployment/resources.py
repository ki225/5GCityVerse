"""Map explicitly supported core components to this pinned Helm adapter."""
from copy import deepcopy
from decimal import Decimal


NF_TYPES = {"AMF", "AUSF", "UDM", "UDR", "NRF", "SMF", "UPF", "PCF", "NSSF"}
PLATFORMS = {"webui", "mongodb"}
MIB = 1024 * 1024


def cpu(value):
    value = str(value)
    return int(Decimal(value[:-1]) if value.endswith("m") else Decimal(value) * 1000)


def memory(value):
    value = str(value)
    for suffix, factor in (("Gi", MIB * 1024), ("Mi", MIB), ("Ki", 1024)):
        if value.endswith(suffix):
            return int(Decimal(value[:-len(suffix)]) * factor)
    return int(value)


def requests(resources, sidecar=None):
    side = (sidecar or {}).get("requests", {})
    millis = resources.cpu_millicores - cpu(side.get("cpu", "0"))
    size = resources.memory_bytes - memory(side.get("memory", "0"))
    if millis < 0 or size < 0:
        raise ValueError("core profile resources do not cover required evidence sidecar")
    return {"cpu": str(millis) + "m", "memory": str(size)}


def set_requests(target, resource, sidecar=None):
    request = requests(resource, sidecar)
    limits = target["resources"]["limits"]
    if cpu(request["cpu"]) > cpu(limits["cpu"]) or memory(request["memory"]) > memory(limits["memory"]):
        raise ValueError("profile requests exceed explicit adapter container limits")
    target["resources"]["requests"] = request


def compile_resources(core, base, central):
    values = deepcopy(base)
    nf = {c.nf_type: c for c in core.components if c.kind == "nf"}
    platform = {c.name: c for c in core.components if c.kind == "platform"}
    if set(nf) != NF_TYPES or set(platform) != PLATFORMS or len(core.components) != len(nf) + len(platform):
        raise ValueError("this pinned Helm adapter requires named NF chain and webui/mongodb; unsupported components are not dropped")
    if any(c.count != 1 for c in core.components):
        raise ValueError("this bootstrap adapter supports one instance per core component")
    if values["nativeRuntime"]["enabled"] is not True:
        raise ValueError("current core profile requires native evidence sidecars")
    evidence = values["nativeRuntime"]
    for kind in sorted(NF_TYPES - {"SMF", "NSSF", "UPF"}):
        target = values["free5gc"]["free5gc-" + kind.lower()][kind.lower()]
        set_requests(target, nf[kind].resources, evidence["ranEvidence"]["resources"] if kind == "AMF" else None)
        target.setdefault("podAnnotations", {})["cityverse.io/site"] = central
    for name in ("smf", "nssf"):
        target = values["city"]["core"][name]
        target["site"] = central
        set_requests(target, nf[name.upper()].resources)
    for name in PLATFORMS:
        target = (values["free5gc"]["mongodb"] if name == "mongodb"
                  else values["free5gc"]["free5gc-webui"]["webui"])
        set_requests(target, platform[name].resources)
        target.setdefault("podAnnotations", {})["cityverse.io/site"] = central
    set_requests(values["bootstrap"]["upf"], nf["UPF"].resources, evidence["upfEvidence"]["resources"])
    set_requests({"resources": values["city"]["gnbResources"]}, core.ran_resources, evidence["ranEvidence"]["resources"])
    return values
