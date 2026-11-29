from __future__ import annotations

from backend.onprem.core.time_codec import iso_datetime
import re
from datetime import datetime, timezone
from backend.onprem.domain.capacity.pod_requests import pod_requests
from backend.onprem.domain.city.profiles import NATIVE_IMAGE_DIGEST as _DIGEST
from backend.onprem.domain.intents.infrastructure import digest
from backend.onprem.domain.intents.pod_spec import matches_pod_spec_leaves


def _dynamic_nf_facts(inventory, commission, receipt, snapshot_revision, *, authority,
                      journal_receipt, existing, existing_targets, evidence):
    """Join existing UPF writer templates and durable creation UIDs, read-only.

    The source catalog authorizes logical identity; only complete live lists
    prove absence. Each target failure stays unknown, without erasing other
    bootstrap/dynamic observations or treating Pod readiness as NF health.
    """
    from copy import deepcopy
    from pathlib import Path
    from infrastructure.onprem.city_compiler.admission import DynamicNfObservationAuthority, spec_leaf_digests
    from backend.onprem.domain.city.observations import NfInstance, InstanceState
    from backend.onprem.domain.city.evidence import Evidence
    result = dict(nf_instances=[], classification={}, targets=[], issues=[])
    try:
        if type(authority) is not DynamicNfObservationAuthority:
            raise ValueError("dynamic_authority_not_configured")
        configured = authority.read(commission)
        source = configured["source"]
        if (source["namespaceUid"] != inventory.policy.namespace_uid or source["clusterUid"] != inventory.policy.cluster_uid
                or receipt.get("configmapsComplete") is not True):
            raise ValueError("dynamic_scope_or_config_census_unavailable")
        if not isinstance(journal_receipt, dict) or set(journal_receipt) != {"opening", "closing"}:
            raise ValueError("dynamic_journal_bracket_required")
        opening, closing = journal_receipt["opening"], journal_receipt["closing"]
        for journal in (opening, closing):
            if (not isinstance(journal, dict) or journal.get("schemaVersion") != "cityverse.capacity-journal-census/v1"
                    or journal.get("source") != "upf-journal" or journal.get("complete") is not True
                    or journal.get("sourcePath") != configured["journalPath"]
                    or journal.get("targetUniverse") != configured["targetUniverse"]
                    or journal.get("revision") != digest({k: v for k, v in journal.items() if k not in {"revision", "observedAt"}})):
                raise ValueError("dynamic_journal_source_mismatch")
        native_open, native_close = (iso_datetime(receipt[k], normalize_z=False) for k in ("openedAt", "closedAt"))
        if (opening["revision"] != closing["revision"]
                or not iso_datetime(opening["observedAt"], normalize_z=False) <= native_open <= native_close
                <= iso_datetime(closing["observedAt"], normalize_z=False) <= datetime.now(timezone.utc)):
            raise ValueError("dynamic_journal_changed_or_unfenced")
        path = Path(configured["journalPath"])
        if path.is_symlink() or not path.is_file():
            raise ValueError("dynamic_journal_identity_changed")
        stat = path.stat()
        if closing.get("sourceIdentity") != [stat.st_dev, stat.st_ino]:
            raise ValueError("dynamic_journal_identity_changed")
        records = {r["id"]: r["value"] for r in closing["targets"]}
        if (len(records) != len(closing["targets"]) or not set(records) <= set(configured["targetUniverse"])):
            raise ValueError("dynamic_journal_target_collision")
        occupied_ids = {v["instance_id"] for v in existing.values()}
        occupied_names = {v["native_identity"] for v in existing_targets}
        if any(row["instanceId"] in occupied_ids or row["targetId"] in occupied_names for row in source["bindings"]):
            raise ValueError("dynamic_bootstrap_identity_collision")
        pods = {p["name"]: p for p in receipt["pods"]}
        configs = {c["name"]: c for c in receipt["configmaps"]}
        backing = inventory.policy.backing[0]
        node = next(n for n in receipt["nodes"] if n["uid"] == backing["backing_uid"])
        def proof(scope):
            base = evidence(scope)
            return Evidence(base.source, base.observed_at, base.valid_until, snapshot_revision,
                base.scope, base.completeness, base.evidence_refs + (
                    digest(source), digest(configured["config"]), closing["revision"]))
        for binding in source["bindings"]:
            target, identifier = binding["targetId"], binding["instanceId"]
            item = dict(target_id=identifier, kind="nf", native_identity=target, pod_uid=None,
                owner_uid=None, state="unknown", kubernetes_ready=False, protocol_health="unknown",
                phase=None, evidence_ref=receipt["evidenceRef"])
            result["targets"].append(item)
            try:
                pod, record = pods.get(target), records.get(target)
                if pod is None:
                    recorded_uids = {r.get("uid") for r in record.get("resources", []) if r.get("kind") == "Pod"} if isinstance(record, dict) else set()
                    if any(p["uid"] in recorded_uids for p in pods.values()):
                        raise ValueError("dynamic_recorded_pod_name_changed")
                    item["state"] = "absent"
                    continue
                if (not isinstance(record, dict) or type(record.get("revision")) is not int
                        or record["revision"] < 0 or not isinstance(record.get("resources"), list)
                        or not isinstance(record.get("owner_id"), str) or not record["owner_id"]):
                    raise ValueError("dynamic_pod_not_recorded")
                template_id, template = configured["targets"][target]
                if record.get("template_id") != template_id or record.get("node_id") not in template["node_ids"]:
                    raise ValueError("dynamic_record_template_mismatch")
                resources = {(r["kind"], r["name"]): r for r in record["resources"]}
                expected_objects = [*template.get("configmaps", []), template["pod"]]
                if (len(resources) != len(record["resources"])
                        or set(resources) != {(o["kind"], o["metadata"]["name"]) for o in expected_objects}
                        or len({r["uid"] for r in resources.values()}) != len(resources)):
                    raise ValueError("dynamic_resource_identity_collision")
                for manifest in expected_objects:
                    kind, name = manifest["kind"], manifest["metadata"]["name"]
                    created = resources[(kind, name)]
                    observed = pod if kind == "Pod" else configs.get(name)
                    operation = created.get("operation_id")
                    if (observed is None or not isinstance(created.get("uid"), str) or not created["uid"]
                            or observed["uid"] != created["uid"] or observed["owner_references"]
                            or not isinstance(operation, str) or not operation):
                        raise ValueError("dynamic_created_owner_or_uid_mismatch")
                    metadata = deepcopy(manifest["metadata"])
                    metadata.setdefault("annotations", {}).update({
                        "cityverse.io/upf-owner": record["owner_id"], "cityverse.io/upf-operation": operation})
                    leaves = spec_leaf_digests({k: metadata.get(k, {}) for k in ("labels", "annotations")})
                    if any(observed["metadata_leaves"].get(k) != v for k, v in leaves.items()):
                        raise ValueError("dynamic_owner_or_metadata_mismatch")
                    if kind == "ConfigMap" and observed["configuration_digest"] != digest(
                            {k: manifest.get(k, {}) for k in ("data", "binaryData")}):
                        raise ValueError("dynamic_configmap_content_mismatch")
                expected_spec = deepcopy(template["pod"]["spec"])
                expected_spec["nodeName"] = record["node_id"]
                if (pod["node_name"] != node["name"] or pod["node_name"] != record["node_id"]
                        or not matches_pod_spec_leaves(spec_leaf_digests(expected_spec),
                            pod["spec_leaves"], admitted=True, admission_actual=pod.get('admission_spec_leaves'))):
                    raise ValueError("dynamic_template_or_host_mismatch")
                if pod["uid"] in existing or pod["uid"] in result["classification"]:
                    raise ValueError("dynamic_pod_identity_collision")
                for declared, statuses in ((template["pod"]["spec"]["containers"], pod["container_statuses"]),
                        (template["pod"]["spec"].get("initContainers", []), pod["init_container_statuses"])):
                    observed = {s["name"]: s for s in statuses}
                    if len(observed) != len(statuses) or set(observed) != {c["name"] for c in declared}:
                        raise ValueError("dynamic_container_incarnation_unknown")
                    for container in declared:
                        status = observed[container["name"]]
                        image = _DIGEST.search(status.get("image_id") or "")
                        if (image is None or image[1] != container["image"].rsplit("@", 1)[1]
                                or not status["container_id"] or type(status["restart_count"]) is not int
                                or status["restart_count"] < 0):
                            raise ValueError("dynamic_container_incarnation_unknown")
                incarnation = digest({"podUid": pod["uid"], "containerEpoch": pod["native_epoch"]})
                state = InstanceState("terminating" if pod["deletion_timestamp"] else
                    "failed" if pod["phase"] == "Failed" else "running" if pod["phase"] == "Running" else "deploying",
                    "ready" if pod["kubernetes_ready"] else "not-ready", "unknown", "unknown", "unknown")
                result["nf_instances"].append(NfInstance(identifier, "UPF", binding["definitionRef"],
                    binding["siteId"], binding["hostRef"], target, (pod["uid"],), incarnation,
                    pod_requests(pod), state, proof("nf:" + identifier)))
                result["classification"][pod["uid"]] = dict(category="nf", component_id=binding["definitionRef"],
                    instance_id=identifier, workload_name=target, owner_uid=None, site_id=binding["siteId"],
                    nf_type="UPF", resources=pod_requests(pod), kubernetes_ready=pod["kubernetes_ready"],
                    phase=pod["phase"], owner_id=record["owner_id"], operation_id=resources[("Pod", target)]["operation_id"],
                    source_evidence=proof("nf:" + identifier))
                item.update(state="observed", pod_uid=pod["uid"], kubernetes_ready=pod["kubernetes_ready"], phase=pod["phase"])
            except (ValueError, KeyError, TypeError, AttributeError) as error:
                code = str(error)
                result["issues"].append(code if re.fullmatch(r"dynamic_[a-z_]{1,70}", code) else "dynamic_target_projection_unavailable")
    except (ValueError, KeyError, TypeError, AttributeError, OSError, StopIteration) as error:
        code = str(error)
        result["issues"].append(code if re.fullmatch(r"dynamic_[a-z_]{1,70}", code) else "dynamic_source_unavailable")
    return result
