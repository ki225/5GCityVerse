"""Compare real post-render output with independently recompiled authority."""
import argparse
import hashlib
import json
from pathlib import Path
import sys
import re
from copy import deepcopy
from dataclasses import dataclass

from .authority import from_environment
from .compiler import canonical_numbers
from .input import UniqueLoader
from .pinned_inputs import checked_bytes, require
import yaml


@dataclass(frozen=True)
class DynamicNfObservationAuthority:
    """Configured source catalog, not a caller-supplied runtime mapping.

    UPF is the existing dynamic producer: its controller's actual templates
    and durable creation journal are joined on every capture. This adapter does
    not create controllers, journals, Pods, or synthetic deployment records.
    """
    path: str

    @classmethod
    def from_path(cls, path, commission):
        authority = cls(str(path))
        authority.read(commission)
        return authority

    @staticmethod
    def _document(path):
        target = Path(path)
        require(target.is_absolute() and not target.is_symlink() and target.is_file(),
                "dynamic_source_path_required")
        raw = checked_bytes(target)
        require(len(raw) <= 1_048_576, "dynamic_source_too_large")
        def unique(pairs):
            result = {}
            for key, value in pairs:
                require(key not in result, "dynamic_source_duplicate_key")
                result[key] = value
            return result
        return json.loads(raw, object_pairs_hook=unique)

    def read(self, commission):
        """Validate source identities and configuration; no manual digest approval."""
        source = self._document(self.path)
        required = {"schemaVersion", "configRevision", "configDigest", "runtimeProfileDigest",
                    "context", "namespace", "namespaceUid", "clusterUid", "controllerConfig", "bindings"}
        contract = commission.compiled["compiledCity"]
        require(isinstance(source, dict) and set(source) == required
                and source["schemaVersion"] == "cityverse.dynamic-nf-observation/v1"
                and source["context"] == commission.context and source["namespace"] == commission.namespace
                and source["configRevision"] == contract["configRevision"]
                and source["configDigest"] == contract["configDigest"]
                and source["runtimeProfileDigest"] == contract["runtimeProfile"]["digest"],
                "dynamic_source_scope_mismatch")
        pin = source["controllerConfig"]
        require(isinstance(pin, dict) and set(pin) == {"path"}, "dynamic_controller_path_required")
        config = self._document(pin["path"])
        require(isinstance(config, dict) and config.get("schema") == "cityverse.upf-controller/v1"
                and config.get("context") == commission.context and config.get("namespace") == commission.namespace
                and isinstance(config.get("journal"), str) and Path(config["journal"]).is_absolute(),
                "dynamic_controller_scope_mismatch")
        templates = config.get("templates")
        require(isinstance(templates, dict), "dynamic_templates_required")
        targets, objects = {}, set()
        for template_id, template in templates.items():
            require(isinstance(template_id, str) and template_id and isinstance(template, dict),
                    "dynamic_template_invalid")
            pod = template.get("pod", {})
            meta, spec = pod.get("metadata", {}), pod.get("spec", {})
            target = meta.get("name")
            require(pod.get("kind") == "Pod" and pod.get("apiVersion") == "v1"
                    and isinstance(target, str) and target and target not in targets
                    and meta.get("namespace", commission.namespace) == commission.namespace
                    and not set(meta) & {"uid", "resourceVersion", "generateName", "ownerReferences"}
                    and isinstance(template.get("node_ids"), list) and template["node_ids"]
                    and all(isinstance(n, str) and n for n in template["node_ids"]),
                    "dynamic_template_identity_invalid")
            containers = spec.get("containers")
            require(isinstance(containers, list) and containers and all(
                isinstance(c, dict) and isinstance(c.get("name"), str)
                and re.fullmatch(r".+@sha256:[a-f0-9]{64}", c.get("image", ""))
                for c in containers + spec.get("initContainers", [])), "dynamic_template_image_unpinned")
            require(len({c["name"] for c in containers}) == len(containers), "dynamic_container_collision")
            for obj in [*template.get("configmaps", []), pod]:
                metadata = obj.get("metadata", {})
                identity = (obj.get("kind"), metadata.get("name"))
                require(identity[0] in {"Pod", "ConfigMap"} and isinstance(identity[1], str)
                        and identity not in objects and obj.get("apiVersion") == "v1"
                        and metadata.get("namespace", commission.namespace) == commission.namespace,
                        "dynamic_template_object_collision")
                objects.add(identity)
            targets[target] = (template_id, template)
        bindings = source["bindings"]
        require(isinstance(bindings, list) and len(bindings) == len(targets), "dynamic_binding_scope_incomplete")
        instance_ids, bound_targets = set(), set()
        sites = {f.id for f in commission.city.definition.facilities if f.kind != "gnb"}
        components = {c["name"]: c for c in contract["coreComponents"]}
        for row in bindings:
            require(isinstance(row, dict) and set(row) == {
                "targetId", "instanceId", "definitionRef", "siteId", "hostRef"}
                and all(isinstance(v, str) and v for v in row.values()), "dynamic_binding_invalid")
            require(row["targetId"] in targets and row["targetId"] not in bound_targets
                    and row["instanceId"] not in instance_ids and row["siteId"] in sites
                    and row["hostRef"] == commission.city.definition.deployment.host_ref
                    and components.get(row["definitionRef"], {}).get("nfType") == "UPF",
                    "dynamic_binding_identity_conflict")
            instance_ids.add(row["instanceId"])
            bound_targets.add(row["targetId"])
        existing = config.get("existing_targets", {})
        require(isinstance(existing, dict) and not set(existing) & set(targets), "dynamic_target_collision")
        return dict(source=source, config=config, targets=targets,
                    targetUniverse=sorted(set(targets) | set(existing)),
                    journalPath=str(Path(config["journal"]).resolve()))


def spec_leaf_digests(value, path=""):
    """Compare declared fields through API defaulting without publishing values."""
    from backend.onprem.domain.intents.infrastructure import digest
    if isinstance(value, dict):
        result = {}
        for key, child in value.items():
            escaped = key.replace("~", "~0").replace("/", "~1")
            result.update(spec_leaf_digests(child, path + "/" + escaped))
        return result
    if isinstance(value, list):
        result = {path + "/$length": digest(len(value))}
        for index, child in enumerate(value):
            result.update(spec_leaf_digests(child, path + "/" + str(index)))
        return result
    return {path: digest(value)}


def rendered_observation_mapping(path, values, *, manifest_digest, namespace):
    """Derive roles from a pinned actual render; no logical/workload-name zip.

    The caller supplies independently validated compiled values and an explicit
    operator manifest byte pin. This is static identity, not runtime readiness.
    """
    from backend.onprem.domain.intents.infrastructure import digest
    target = Path(path)
    require(target.is_absolute() and not target.is_symlink() and target.is_file(),
            "explicit regular rendered manifest required")
    raw = target.read_bytes()
    require("sha256:" + hashlib.sha256(raw).hexdigest() == manifest_digest,
            "rendered manifest content pin differs")
    validate_rendered(target, values)
    require(target.read_bytes() == raw, "rendered manifest changed during validation")
    docs = list(yaml.load_all(raw, Loader=UniqueLoader))
    controllers = [d for d in docs if d["kind"] in {"Deployment", "StatefulSet"}]
    components = values["compiledCity"]["coreComponents"]
    selected = values["bootstrap"]["selectedGnbId"]
    expected = [dict(componentId=c["name"], kind=c["kind"], nfType=c["nfType"], count=c["count"])
                for c in components]
    slots = {u["name"]: u for u in values["city"].get("upfs", ())}
    for slot in slots.values():
        if not slot["replicas"]:
            expected.append(dict(componentId=slot["name"], kind="nf", nfType="UPF", count=0))
    for gnb_id in (selected, *values["bootstrap"].get("additionalGnbIds", ())):
        expected.append(dict(componentId=gnb_id, kind="ran", nfType=None, count=1))
    result, used = [], set()
    for component in expected:
        matches = []
        for doc in controllers:
            labels = doc["spec"]["template"]["metadata"].get("labels", {})
            role = labels.get("nf") or labels.get("cityverse.io/component")
            if role is None and (labels.get("cityverse.io/role") == "core"
                                 or labels.get("app.kubernetes.io/name") == "mongodb"):
                role = labels.get("app.kubernetes.io/name")
            if component["kind"] == "ran":
                matched = (labels.get("cityverse.io/role") == "ran"
                           and labels.get("cityverse.io/cell-id") == component["componentId"])
            else:
                matched = role == (component["nfType"].lower() if component["nfType"] else component["componentId"])
            if matched and component["nfType"] == "UPF":
                name = component["componentId"] if not component["count"] else values["bootstrap"]["upf"]["name"]
                matched = doc["kind"] == "Deployment" and doc["metadata"]["name"] == name
            if matched:
                matches.append(doc)
        require(len(matches) == 1, "rendered component role missing or ambiguous: " + component["componentId"])
        doc = matches[0]
        key = (doc["kind"], doc["metadata"]["name"])
        require(key not in used and doc["metadata"].get("namespace") == namespace,
                "foreign or multiply classified workload")
        used.add(key)
        require(doc["spec"].get("replicas", 1) == component["count"], "component replica count differs")
        labels = doc["spec"]["template"]["metadata"]["labels"]
        # gNB is a distinct facility, funded by hostEnvelope.ranReserve, not
        # an NF occupying the central infrastructure site's fixed budget.
        site = None if component["kind"] == "ran" else values["bootstrap"]["centralSiteId"]
        if key[1] in slots:
            site = slots[key[1]]["site"]
        if component["kind"] != "ran":
            require(labels.get("cityverse.io/compute-site-id", labels.get("cityverse.io/site")) == site,
                    "rendered component site differs from bootstrap")
        entry = {**component, "workloadKind": key[0], "workloadName": key[1],
            "siteId": site, "gnbId": component["componentId"] if component["kind"] == "ran" else None,
            "roleLabels": {k: labels[k] for k in ("nf", "app.kubernetes.io/name", "cityverse.io/component",
                "cityverse.io/runtime", "cityverse.io/role", "cityverse.io/site", "cityverse.io/compute-site-id",
                "cityverse.io/cell-id") if k in labels},
            "templateLeaves": spec_leaf_digests(doc["spec"]["template"]["spec"]),
            "containerNames": [c["name"] for c in doc["spec"]["template"]["spec"]["containers"]]}
        if key[0] == "StatefulSet":
            # Keep the retained render's materialization authority, not a spec
            # inferred from whatever Pods/PVCs happen to exist at observation.
            # This controller shape is consumed by stateful_pod_expected_spec.
            spec = doc["spec"]
            start = spec.get("ordinals", {}).get("start", 0)
            replicas = spec.get("replicas", 1)
            require(type(start) is int and start >= 0
                    and type(replicas) is int and replicas >= 0,
                    "invalid rendered StatefulSet ordinal range")
            entry["statefulManifest"] = deepcopy(dict(kind=key[0],
                metadata=dict(name=key[1], namespace=namespace),
                spec=dict(replicas=replicas, ordinals=dict(start=start),
                    template=spec["template"],
                    volumeClaimTemplates=spec.get("volumeClaimTemplates", []))))
        result.append(entry)
    require(len(used) == len(controllers), "unclassified workload in bootstrap renderer")
    contract = values["compiledCity"]
    binding = dict(schemaVersion="cityverse.rendered-observation-mapping/v1", namespace=namespace,
        configRevision=contract["configRevision"], configDigest=contract["configDigest"],
        runtimeProfileDigest=contract["runtimeProfile"]["digest"], manifestDigest=manifest_digest,
        workloads=result)
    binding["mappingDigest"] = digest(binding)
    return binding


def validate_rendered(path, values):
    documents = list(yaml.load_all(Path(path).read_text(encoding="utf-8"), Loader=UniqueLoader))
    names = {}
    for document in documents:
        key = (document["kind"], document["metadata"]["name"])
        require(key not in names, "duplicate resource at city authority boundary")
        names[key] = document
    city = json.loads(names[("ConfigMap", "cityverse-city-inventory")]["data"]["city.json"])
    inventory = json.loads(names[("ConfigMap", "cityverse-virtual-sites")]["data"]["virtual-sites.json"])
    require(canonical_numbers(city) == canonical_numbers(values["city"]),
            "rendered city differs from external operator authority")
    require(canonical_numbers(inventory["compiledCity"]) == canonical_numbers(values["compiledCity"]),
            "rendered compiled contract differs from external operator authority")
    for site in inventory["sites"]:
        expected = values["city"]["sites"][site["siteId"]]
        require(site.get("maxNfPods") == expected.get("maxNfPods")
                and site["admissionBudget"] == expected["admissionBudget"]
                and site["deploymentEligibility"] == expected["deploymentEligibility"]
                and site["servingCandidate"] is False,
                "site inventory differs from trusted capacity/candidate authority")
    bootstrap = json.loads(names[("ConfigMap", "cityverse-bootstrap-contract")]["data"]["bootstrap.json"])
    require(bootstrap["centralSiteId"] == values["bootstrap"]["centralSiteId"]
            and bootstrap["selectedGnbId"] == values["bootstrap"]["selectedGnbId"],
            "bootstrap selection differs from external operator authority")
    require(bootstrap.get("nativePair") == values["bootstrap"].get("nativePair"),
            "native pair differs from external operator authority")
    selected = values["bootstrap"]["selectedGnbId"]
    configs = {selected: values["bootstrap"]["gnbConfiguration"], **values["bootstrap"].get("gnbConfigurations", {})}
    workloads = {cell["id"]: cell["workload"] for cell in values["city"]["gnbs"] if cell["id"] in configs}
    require(bootstrap.get("additionalGnbIds", []) == values["bootstrap"].get("additionalGnbIds", [])
            and bootstrap.get("deployedGnbWorkloads", {selected: bootstrap["gnbWorkloadId"]}) == workloads,
            "deployed gNB set differs from external operator authority")
    for cell_id, expected_config in configs.items():
        name = workloads[cell_id]
        configuration = json.loads(names[("ConfigMap", name + "-config")]["data"]["gnb.json"])
        require(configuration == expected_config, "native RAN configuration differs from external operator authority")
        pod = names[("Deployment", name)]["spec"]["template"]
        annotations = pod["metadata"]["annotations"]
        require(annotations.get("cityverse.io/config-revision") == values["compiledCity"]["configRevision"]
                and annotations.get("cityverse.io/runtime-profile-digest") == values["compiledCity"]["runtimeProfile"]["digest"]
                and pod["spec"]["containers"][0]["image"] == bootstrap["ranCapability"]["image"],
                "native RAN revision or image differs from external operator authority")
    if values["bootstrap"].get("nativePair") is not None:
        pair = values["bootstrap"]["nativePair"]
        require(bootstrap["ranCapability"]["image"] == pair["image"],
                "native pair image differs from external operator authority")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rendered", required=True)
    args = parser.parse_args()
    try:
        values, _ = from_environment()
        validate_rendered(args.rendered, values)
        print(json.dumps({"cityAuthorityStatus": "external-input-recompiled",
                          "configRevision": values["compiledCity"]["configRevision"],
                          "liveReady": False}), file=sys.stderr)
        return 0
    except (ValueError, TypeError, KeyError, OSError, yaml.YAMLError) as error:
        print("city authority admission failed: " + str(error), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
