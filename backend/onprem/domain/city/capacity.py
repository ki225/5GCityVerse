"""Pure reconstruction of shared-host/site capacity from a pinned owner census."""
from datetime import datetime
from typing import Literal

from .definitions import Issue, Resources, Value
from .evidence import evidence_problem
from .observations import CitySnapshot
from .profiles import AdmissionProfile
from .validation import ProfilePin, ValidatedCity


class CapacityBalance(Value):
    cap: Resources
    allocated: Resources
    pending: Resources
    reserve: Resources
    remaining: Resources
    exceeded: bool


class SiteCapacity(Value):
    site_id: str
    cap: Resources
    balance: CapacityBalance | None


class CapacityReport(Value):
    status: Literal["known", "blocked"]
    policy_pin: ProfilePin | None
    host_ref: str
    failure_domain: str | None
    host: CapacityBalance | None
    sites: tuple[SiteCapacity, ...]
    issues: tuple[Issue, ...]


def _balance(cap: Resources, allocated: Resources, pending: Resources,
             reserve: Resources = Resources(0, 0)) -> CapacityBalance:
    used = allocated.plus(pending).plus(reserve)
    remaining = Resources(cap.cpu_millicores - used.cpu_millicores, cap.memory_bytes - used.memory_bytes)
    return CapacityBalance(cap, allocated, pending, reserve, remaining, not used.fits(cap))


def read_capacity(city: ValidatedCity, snapshot: CitySnapshot, now: datetime,
                  policy: AdmissionProfile | None, pin: ProfilePin | None,
                  initial_issues: tuple[Issue, ...] = ()) -> CapacityReport:
    """No amounts are inferred from Pod usage, site caps, missing or stale census."""
    definition = city.definition
    sites = tuple(f for f in definition.facilities if f.kind != "gnb")
    caps = {s.id: city.profile(s.capacity_profile_ref, "capacity").cap for s in sites}
    issues = list(initial_issues)

    def block(field, reason, code="evidence-unavailable"):
        issues.append(Issue(code, field, reason))

    if (snapshot.city_id != definition.city_id or snapshot.config_revision != city.config_revision
            or snapshot.scope != "city"):
        block("$.snapshotRevision", "city/config/scope mismatch", "revision-conflict")
    problem = evidence_problem(snapshot.evidence, snapshot.snapshot_revision, "city", now)
    if problem:
        block("$.evidence", problem)
    if policy is None or pin is None:
        block("$.policyRef", "explicit resolved admission profile required", "provisioning-prerequisite-missing")
    elif policy.resource_basis != "requests" or policy.overcommit != "forbidden":
        block("$.policyRef", "unsupported accounting policy; only explicit requests/no-overcommit implemented", "unsupported-policy")
    host = snapshot.host
    if host is None:
        block("$.host", "host capacity missing")
    else:
        problem = evidence_problem(host.evidence, snapshot.snapshot_revision, "host:" + host.host_id, now)
        if problem or host.host_id != definition.deployment.host_ref or not host.failure_domain:
            block("$.host", problem or "host/failure-domain mismatch")
        if pin and host.accounting_policy_ref != pin.ref:
            block("$.host.accountingPolicyRef", "host accounting policy differs from requested policy", "revision-conflict")
        for field in ("allocatable", "allocated", "pending", "system_reserve"):
            amount = getattr(host, field)
            if amount is None:
                block("$.host." + field, "resource amount unknown")
            elif amount.cpu_millicores < 0 or amount.memory_bytes < 0:
                block("$.host." + field, "negative resource amount", "evidence-conflict")
    census = snapshot.resource_census
    if census is None:
        block("$.resourceCensus", "complete owner-keyed census required; cannot assume zero")
    else:
        problem = evidence_problem(census.evidence, snapshot.snapshot_revision, "resources:" + definition.deployment.host_ref, now)
        if problem:
            block("$.resourceCensus.evidence", problem)
        if census.admitted_config_revision != city.config_revision:
            block("$.resourceCensus.admittedConfigRevision", "configuration reload cannot alter admitted site caps", "revision-conflict")
        if pin and (census.accounting_policy_ref != pin.ref or census.accounting_policy_digest != pin.digest):
            block("$.resourceCensus.accountingPolicyRef", "accounting profile pin mismatch", "revision-conflict")
        owners = [a.owner_id for a in census.accounts]
        if len(set(owners)) != len(owners):
            block("$.resourceCensus.accounts", "duplicate accounting owner; reconcile promotion/history before summing", "evidence-conflict")
        subjects = [a.subject_ref for a in census.accounts]
        if len(set(subjects)) != len(subjects):
            block("$.resourceCensus.accounts", "same chargeable subject has multiple accounting owners/categories", "evidence-conflict")
        instance_refs = [a.instance_id for a in census.accounts if a.instance_id is not None]
        if len(set(instance_refs)) != len(instance_refs):
            block("$.resourceCensus.accounts", "runtime instance is charged more than once across accounting categories", "evidence-conflict")
        for account in census.accounts:
            path = "$.resourceCensus.accounts:" + account.owner_id
            if (not account.owner_id.strip() or not account.operation_id.strip()
                    or not account.subject_ref or not account.subject_ref.strip()
                    or account.host_ref != definition.deployment.host_ref
                    or (account.site_ref is not None and account.site_ref not in caps)):
                block(path, "invalid owner/operation/host/site reference", "evidence-conflict")
            if account.category == "nf" and (account.site_ref is None or not account.nf_type):
                block(path, "NF accounting requires site and type", "evidence-conflict")
            if account.resources.cpu_millicores < 0 or account.resources.memory_bytes < 0:
                block(path, "negative resource amount", "evidence-conflict")
            problem = evidence_problem(account.evidence, snapshot.snapshot_revision, "resource:" + account.owner_id, now)
            if problem:
                block(path, problem)
            if account.state == "unknown":
                block(path, "allocation outcome unknown; reconcile without releasing capacity")
            if account.state == "pending":
                from backend.onprem.domain.city.candidate_facts import verified_bootstrap_hold
                if verified_bootstrap_hold(account):
                    continue
                if account.expires_at is None:
                    block(path, "pending reservation expiry is not configured")
                elif account.expires_at.tzinfo is None or account.expires_at.utcoffset() is None:
                    block(path, "reservation expiry needs UTC offset", "evidence-conflict")
                elif account.expires_at <= now:
                    block(path, "expired pending reservation requires reconciliation; not automatically released")
        # The census covers every actual NF. Pending resources need not have an
        # instance yet; this is what makes empty-site 0->1 proposals possible.
        if snapshot.nf_instances is None:
            block("$.nfInstances", "NF census unknown")
        else:
            nf_ids = [nf.instance_id for nf in snapshot.nf_instances]
            if len(set(nf_ids)) != len(nf_ids):
                block("$.nfInstances", "duplicate instance in NF census", "evidence-conflict")
            for nf in snapshot.nf_instances:
                problem = evidence_problem(nf.evidence, snapshot.snapshot_revision, "nf:" + nf.instance_id, now,
                                           allow_city=snapshot.scope == "city" and snapshot.evidence.completeness == "complete")
                if problem:
                    block("$.nfInstances:" + nf.instance_id, problem)
                owners = [a for a in census.accounts if a.category == "nf" and a.instance_id == nf.instance_id]
                if len(owners) != 1:
                    block("$.nfInstances:" + nf.instance_id, "NF has missing/duplicate accounting owner", "evidence-conflict")
                elif (owners[0].state != "allocated" or owners[0].site_ref != nf.site_ref
                      or owners[0].nf_type != nf.nf_type or owners[0].host_ref != nf.host_ref
                      or nf.resources is None or owners[0].resources != nf.resources):
                    block("$.nfInstances:" + nf.instance_id, "NF resource/placement ownership differs from census", "evidence-conflict")
            nf_ids = {nf.instance_id for nf in snapshot.nf_instances}
            for account in census.accounts:
                if account.category == "nf" and account.state == "allocated" and account.instance_id not in nf_ids:
                    block("$.resourceCensus.accounts", "allocated NF missing from instance census", "evidence-conflict")
                if account.instance_id in nf_ids and account.category != "nf":
                    block("$.resourceCensus.accounts", "actual NF cannot be relabeled as another accounting category", "evidence-conflict")
            # Pod sharing is legal, but counting the same Pod's requests once per
            # logical NF is not. This implementation supports explicit separate
            # container allocation subjects; opaque shared aggregates need a richer
            # collector ownership mapping and are deliberately unsupported.
            pod_consumers: dict[str, list] = {}
            for nf in snapshot.nf_instances:
                for pod_uid in nf.pod_uids:
                    pod_consumers.setdefault(pod_uid, []).append(nf)
            for pod_uid, consumers in pod_consumers.items():
                if len(consumers) <= 1:
                    continue
                for nf in consumers:
                    accounts = [a for a in census.accounts if a.instance_id == nf.instance_id]
                    prefix = "container:" + pod_uid + ":"
                    if (len(accounts) != 1 or len(nf.pod_uids) != 1 or not accounts[0].subject_ref
                            or not accounts[0].subject_ref.startswith(prefix)
                            or not accounts[0].subject_ref[len(prefix):].strip()):
                        block("$.resourceCensus.accounts", "shared Pod requires explicit unique container-level accounting subjects",
                              "unsupported-accounting")
        if snapshot.gnb_instances is None:
            block("$.gnbInstances", "RAN census unknown")
        else:
            gnb_ids = [g.instance_id for g in snapshot.gnb_instances]
            if len(set(gnb_ids)) != len(gnb_ids):
                block("$.gnbInstances", "duplicate instance in RAN census", "evidence-conflict")
            for gnb in snapshot.gnb_instances:
                problem = evidence_problem(gnb.evidence, snapshot.snapshot_revision, "gnb:" + gnb.instance_id, now,
                                           allow_city=snapshot.scope == "city" and snapshot.evidence.completeness == "complete")
                if problem:
                    block("$.gnbInstances:" + gnb.instance_id, problem)
                accounts = [a for a in census.accounts if a.instance_id == gnb.instance_id]
                if len(accounts) != 1:
                    block("$.gnbInstances:" + gnb.instance_id, "RAN has missing/duplicate accounting owner", "evidence-conflict")
                elif (accounts[0].category != "ran" or accounts[0].state != "allocated"
                      or accounts[0].host_ref != gnb.host_ref or accounts[0].nf_type is not None):
                    block("$.gnbInstances:" + gnb.instance_id, "RAN accounting category/state/host differs from census", "evidence-conflict")
            for account in census.accounts:
                if account.category == "ran" and account.state == "allocated" and account.instance_id not in gnb_ids:
                    block("$.resourceCensus.accounts", "allocated RAN missing from instance census", "evidence-conflict")
    zero = Resources(0, 0)
    allocated, pending = zero, zero
    site_allocated = {site: zero for site in caps}
    site_pending = {site: zero for site in caps}
    if not issues:
        for account in census.accounts:
            if account.state == "allocated":
                allocated = allocated.plus(account.resources)
                if account.site_ref:
                    site_allocated[account.site_ref] = site_allocated[account.site_ref].plus(account.resources)
            else:
                pending = pending.plus(account.resources)
                if account.site_ref:
                    site_pending[account.site_ref] = site_pending[account.site_ref].plus(account.resources)
        if host.allocated != allocated or host.pending != pending:
            block("$.host", "aggregate and unique-owner census differ; cannot double count or omit workloads", "evidence-conflict")
    if issues:
        return CapacityReport("blocked", pin, definition.deployment.host_ref,
                              host.failure_domain if host else None, None,
                              tuple(SiteCapacity(site, cap, None) for site, cap in caps.items()), tuple(issues))
    return CapacityReport("known", pin, definition.deployment.host_ref, host.failure_domain,
                          _balance(host.allocatable, allocated, pending, host.system_reserve),
                          tuple(SiteCapacity(site, cap, _balance(cap, site_allocated[site], site_pending[site]))
                                for site, cap in caps.items()), ())
