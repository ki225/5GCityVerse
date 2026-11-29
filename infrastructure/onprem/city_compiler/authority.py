"""Load selected input paths; validate configuration without manual hash approval."""
import os
from .input import load, load_city, UniqueLoader
from .pinned_inputs import checked_bytes, exact_path, require
import yaml


def recompile(path):
    manifest = yaml.load(checked_bytes(path), Loader=UniqueLoader)
    fields = {"schemaVersion", "cityInput", "baseValues", "upfProfile", "overlays"}
    require(isinstance(manifest, dict) and set(manifest) == fields
            and manifest["schemaVersion"] == "cityverse.city-inputs/v1", "invalid city input-path manifest")
    require(isinstance(manifest["overlays"], list), "authority overlays must be an explicit ordered list")
    for name in [manifest[k] for k in ("cityInput", "baseValues", "upfProfile")] + manifest["overlays"]:
        exact_path(name)
    definition, profiles, runtime = load_city(manifest["cityInput"])
    from .__main__ import merge
    from .compiler import compile_city
    base = load(manifest["baseValues"])
    for name in manifest["overlays"]:
        overlay = load(name)
        require(not (set(overlay.get("city", {})) - {"placement"})
                and "bootstrap" not in overlay and "compiledCity" not in overlay,
                "authority operational overlay cannot override city/bootstrap")
        base = merge(base, overlay)
    base["bootstrap"]["upf"] = load(manifest["upfProfile"])
    compiled = compile_city(definition, profiles, runtime, base)
    return compiled, manifest


def from_environment():
    path = os.environ.get("CITYVERSE_CITY_INPUTS_FILE")
    require(path, "city input-path manifest required")
    return recompile(path)
