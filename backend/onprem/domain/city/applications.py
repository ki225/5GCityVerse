"""Read application runtime evidence and validate its profiles, placements and endpoints."""
import re

from .definitions import Issue
from .validation import ProfilePin


def port_issues(ports, object_ref):
    if not ports:
        return [Issue("provisioning-prerequisite-missing", object_ref, "explicit nonempty port/protocol set required")]
    issues = []
    if (len({p.name for p in ports}) != len(ports) or len({(p.protocol, p.port) for p in ports}) != len(ports)
            or any(not p.name.strip() or not 1 <= p.port <= 65535 for p in ports)):
        issues.append(Issue("invalid-definition", object_ref, "duplicate or invalid port name/protocol/number"))
    return issues


def profile_issues(profile, catalog, ref):
    issues, pins = [], []
    if (not re.fullmatch(r"\S+@sha256:[0-9a-fA-F]{64}", profile.server_image_ref)
            or not re.fullmatch(r"\S+@sha256:[0-9a-fA-F]{64}", profile.client_image_ref)
            or not profile.tool_version.strip()):
        issues.append(Issue("invalid-definition", ref, "explicit digest-pinned images and tool version required"))
    if (profile.max_concurrent_flows_per_instance <= 0 or profile.resources.cpu_millicores < 0
            or profile.resources.memory_bytes < 0 or not profile.service_ids
            or len(set(profile.service_ids)) != len(profile.service_ids)):
        issues.append(Issue("invalid-definition", ref, "invalid resource/concurrency/service profile"))
    issues.extend(port_issues(profile.ports, ref))
    if profile.placement not in ("central-only", "allowed-sites") or not profile.execution_policy_ref:
        issues.append(Issue("provisioning-prerequisite-missing", ref, "explicit placement and execution policy required"))
        return issues, pins
    try:
        record, policy = catalog.resolve(profile.execution_policy_ref, "application-execution")
    except (LookupError, ValueError) as exc:
        issues.append(Issue("unresolved-reference", ref, str(exc)))
        return issues, pins
    pins.append(ProfilePin(record.ref, record.version, record.digest, record.kind))
    if (any(p.max_attempts <= 0 or p.timeout_ms <= 0 for p in (policy.probe, policy.startup_retry))
            or not 0 < policy.drain.timeout_ms <= 30000 or not policy.require_ue_user_plane_probe or not policy.require_return_path
            or not policy.require_stop_proof or not policy.require_saved_results_before_cleanup
            or not policy.require_empty_consumer_census):
        issues.append(Issue("invalid-definition", ref, "positive bounded execution parameters and UE/return path checks required"))
    retention = policy.retention
    if retention.mode != "manual-removal":
        issues.append(Issue("unsupported-policy", ref, "approved lifecycle retains results without automatic expiry"))
    if (not retention.results_store_ref.strip() or not retention.require_content_digest
            or retention.mode == "ttl" and (retention.ttl_seconds is None or retention.ttl_seconds <= 0)
            or retention.mode == "manual-removal" and retention.ttl_seconds is not None):
        issues.append(Issue("invalid-definition", ref, "explicit consistent result preservation/retention policy required"))
    return issues, pins
