"""Targeted runtime identity invariants; no assumption that NF and Pod are 1:1."""
from .definitions import Issue


def nf_identity_issues(instance, siblings, host_ref: str, site_ids: set[str]) -> list[Issue]:
    issues = []
    if any(not value.strip() for value in (instance.instance_id, instance.nf_type, instance.definition_ref,
                                          instance.site_ref, instance.host_ref, instance.incarnation)):
        issues.append(Issue("evidence-conflict", instance.instance_id, "NF identity/incarnation/definition reference incomplete"))
    if not instance.native_identity or not instance.native_identity.strip():
        issues.append(Issue("evidence-unavailable", instance.instance_id, "native NF identity unproven"))
    elif any(other.instance_id != instance.instance_id and other.nf_type == instance.nf_type
             and other.native_identity == instance.native_identity for other in siblings):
        issues.append(Issue("evidence-conflict", instance.instance_id, "multiple logical NFs alias the same native identity"))
    if instance.host_ref != host_ref or instance.site_ref not in site_ids:
        issues.append(Issue("evidence-conflict", instance.instance_id, "NF placement reference mismatch"))
    if len(set(instance.pod_uids)) != len(instance.pod_uids) or any(not uid.strip() for uid in instance.pod_uids):
        issues.append(Issue("evidence-conflict", instance.instance_id, "invalid Pod references"))
    return issues


def gnb_identity_issues(instance, siblings, host_ref: str, definition_ids: set[str]) -> list[Issue]:
    issues = []
    if any(not value.strip() for value in (instance.instance_id, instance.gnb_id, instance.host_ref, instance.incarnation)):
        issues.append(Issue("evidence-conflict", instance.instance_id, "gNB identity/incarnation incomplete"))
    if not instance.native_identity or not instance.native_identity.strip():
        issues.append(Issue("evidence-unavailable", instance.instance_id, "native gNB identity unproven"))
    elif any(other.instance_id != instance.instance_id and other.native_identity == instance.native_identity for other in siblings):
        issues.append(Issue("evidence-conflict", instance.instance_id, "multiple logical gNBs alias the same native identity"))
    if instance.host_ref != host_ref or instance.gnb_id not in definition_ids:
        issues.append(Issue("evidence-conflict", instance.instance_id, "gNB placement reference mismatch"))
    return issues
