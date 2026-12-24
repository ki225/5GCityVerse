"""Actuate a single model-selected change against the running round's resources."""

import asyncio
from contextlib import AsyncExitStack
import logging
from math import ceil
import os
import stat
import time
from uuid import uuid4

import msgspec

from backend.onprem.core import agent_gateway
from backend.onprem.core.operation_step import logged_step, operation_step
from backend.onprem.domain.city.scenario import ScenarioDefinition
from backend.onprem.domain.city.startup import deployed_gnb_cells
from backend.onprem.domain.intents.managed_actions import scale_rejection
from backend.onprem.domain.intents.quality_targets import rate_direction
from backend.onprem.domain.scenarios.continuity import ContinuityConflict, interrupts, protected_ues
from backend.onprem.orchestration.managed_rounds.action_candidates import AMBR_HEADROOM, MIN_RESTRICT_KBPS
from backend.onprem.runtime.resources.ambr_overrides import overrides_for
from backend.onprem.runtime.resources.kube_cache import KubectlError, KubectlTimeout
from backend.onprem.runtime.resources.nf_scaling import owns_replica
from backend.onprem.runtime.resources.site_budget import (context_view, move_room, moving_need, room, site_of, spec_requests,
                                                          with_claims)
from backend.onprem.runtime.resources.upf_slots import DRAIN_POLL_SECONDS, UpfSlotRejected, registry_for
from backend.onprem.runtime.scenarios.demand_resources import DemandResources, labels
from backend.onprem.runtime.scenarios import decision_readback
from backend.onprem.runtime.traffic.scenario_job import ScenarioJob, context_text
from backend.onprem.runtime.ue.direct_gnb import candidates, deploy, serving_topology
from backend.onprem.runtime.ue.scenario_latency import ScenarioLatency

LOG = logging.getLogger(__name__)

# Seconds a delete may wait for the object to disappear; a loaded node needs well over the default 20.
DELETE_WAIT = 40
# Each retry requires an authoritative read and an unchanged Deployment.
SCALE_TIMEOUTS = (20, 30, 45)
# Seconds of the action deadline kept for unregistering and deleting the slot after the sessions are gone.
DRAIN_REMOVAL_MARGIN = 15
# Seconds a failed steer_session gets to steer the session back (the same as the steer's own limit), and the margin the
# action deadline keeps beyond it so the steer back's own limit fires first and the original error survives.
STEER_BACK_TIMEOUT = 180
STEER_BACK_MARGIN = 10


class ActionRejected(ValueError):
    """The action was refused by validation before anything was written, so it changed nothing (applied=False)."""


class OperationRepeated(RuntimeError):
    """A resent operation that is not run again. Not an ActionRejected: the first request may have changed the network."""

    code = "scenario.operation_repeated"


# What the executor can change: per kind the fields it needs, then the ones it also takes. Their ranges are checked where the
# live rows are known; every other field (an owner, a SUPI, an address ...) is refused instead of ignored.
ACTION_FIELDS = dict(
    start_service_flows=(dict(demandId=str), {}),
    stop_service_flows=(dict(demandId=str), {}),
    place_application=(dict(demandId=str, site=str), {}),
    remove_application=(dict(demandId=str), {}),
    reestablish_sessions=(dict(demandId=str), {}),
    reattach_ue=(dict(demandId=str, gnb=str), {}),
    update_qos=(dict(demandId=str, uplinkKbps=int, downlinkKbps=int), dict(restrict=bool, protects=list)),
    steer_session=(dict(demandId=str, upf=str), dict(rollback=bool)),
    deploy_upf=(dict(slot=str), {}),
    drain_upf=(dict(slot=str), {}),
    deploy_gnb=(dict(facility=str), {}),
    scale_nf=(dict(deployment=str, replicas=int), dict(recovery=bool)),
)


def check_fields(action):
    """ActionRejected unless the action has exactly the fields its kind supports, each of the right type.

    The reasons are recorded, so they never repeat an unknown kind, and of the unknown fields only plain words (no SUPI or
    address)."""
    kind = action.get("kind") if isinstance(action, dict) else None
    if not isinstance(kind, str) or kind not in ACTION_FIELDS:
        raise ActionRejected("Unknown round action")
    required, optional = ACTION_FIELDS[kind]
    allowed = dict(required, **optional)
    unsupported = sorted({k if isinstance(k, str) and k.isalpha() and len(k) <= 32 else "invalid"
                          for k in set(action) - set(allowed) - {"kind"}})
    if unsupported:
        raise ActionRejected(f"{kind} cannot change {', '.join(unsupported)}")
    wrong = {k for k, expected in allowed.items() if (k in required or k in action) and type(action.get(k)) is not expected}
    if "protects" in action and "protects" not in wrong and not all(isinstance(k, str) and k for k in action["protects"]):
        wrong.add("protects")
    if wrong:
        raise ActionRejected(f"{kind} needs a valid {', '.join(sorted(wrong))}")


def unmet_precondition(kind, action, row):
    """What must happen to this demand before the action may run, None when it is ready (steer_destination checks a steer).

    A missing field is not a refusal: rows of older rounds do not have them all."""
    if kind in ("update_qos", "reattach_ue", "place_application", "start_service_flows") and row.get("state") == "failed":
        return f"demand {row['demandId']} has failed and must be re-established first"
    if kind in ("update_qos", "start_service_flows") and row.get("pduEstablished") is False:
        return "the UE has no established PDU session"
    if kind == "update_qos" and row.get("pduSessionId") is None:
        return "the UE has no PDU session to change"
    if kind == "start_service_flows" and row.get("applicationReady") is False:
        return "the application is not ready"
    if kind == "start_service_flows" and row.get("trafficStarted") and not row.get("trafficStopped"):
        return "the traffic already runs"
    if kind == "place_application" and row.get("applicationSite") == action["site"]:
        return f"the application already runs at {action['site']}"
    return None


BASIS_FIELDS = ("ueId", "actualGnbId", "upfId", "pduSessionId", "pduEstablished", "applicationSite", "trafficStarted")


def action_basis(action, rows, slots):
    """The facts a chosen action rests on: path, session and application of the UEs it names (for a drain, of the demands on
    the slot) and the state of the UPF slot it names. Measurements are left out: they change all the time."""
    named = {action.get("demandId"), *(action.get("protects") or ())}
    ues = {r["ueId"] for r in rows if r["demandId"] in named}
    slot = action.get("slot") or action.get("upf")
    facts = {r["demandId"]: [*(r.get(k) for k in BASIS_FIELDS), r.get("state") == "failed"] for r in rows
             if r["ueId"] in ues or action["kind"] == "drain_upf" and r.get("upfId") == slot}
    if slot:
        facts[f"UPF {slot}"] = (slots.get(slot) or {}).get("state")
    return facts


def basis_change(planned, now):
    """Why an action planned on other facts must be decided again, None when the facts still hold. Other UEs do not matter."""
    changed = sorted(k for k in planned.keys() | now.keys() if planned.get(k) != now.get(k))
    return f"{', '.join(changed)} changed since the decision was made" if changed else None


def _restore_basis(rows):
    """The original lock is released before a steer-back. Never replace another session or application."""
    return {key: tuple(row.get(k) for k in (*BASIS_FIELDS, "state", "podUid", "applicationPodUid", "jobStartedAt",
                                             "trafficStopped", "resumeTraffic")) for key, row in rows.items()}


def action_catalog(context, config):
    if not getattr(context, "bootstrap_commission", None) or not getattr(context, "kube_cache", None):
        return {}
    catalog = dict(
        start_service_flows="iperf",
        stop_service_flows="iperf",
        place_application="kubernetes",
        remove_application="kubernetes",
        reestablish_sessions="ue-control",
    )
    if candidates(context):
        catalog["deploy_gnb"] = "kubernetes"
    if len(deployed_gnb_cells(serving_topology(context))) > 1:
        catalog["reattach_ue"] = "ue-control"
    if config.get("kubernetes_scale", {}).get("deployments"):
        catalog["scale_nf"] = "kubernetes_scale"
    registry = registry_for(context)
    if registry is not None and registry.capable:
        # The city declares UPF slots and the SMF can register a UPF at run time.
        catalog.update(deploy_upf="upf-control", steer_session="upf-control", drain_upf="upf-control")
    socket_path = os.environ.get("CITYVERSE_MANAGED_QOS_SOCKET")
    try:
        qos_ready = bool(socket_path and stat.S_ISSOCK(os.stat(socket_path).st_mode))
    except OSError:
        qos_ready = False
    if config.get("qos") and qos_ready:
        catalog["update_qos"] = "smf-qer"
    return catalog


# Bytes on the wire per iperf datagram: scenario traffic sends -l 1200 UDP payloads, plus the 28-byte IP+UDP header.
UDP_PAYLOAD, UDP_HEADER = 1200, 28
# One echo probe packet (payload 28 + IP/UDP 28 bytes) per intervalMs, in each direction.
ECHO_PACKET_BYTES = 56
AMBR_CEILING_KBPS = 500000


def minimum_ambr(row, rows):
    """Lowest session AMBR (decimal kbps) that does not throttle the demands sharing this UE's PDU session: the larger of the
    offered uplink / downlink with headers, plus the echo probe traffic, with 25% burst headroom."""
    offered = {"UL": 0, "DL": 0}
    echo = 0
    for peer in rows:
        if peer["ueId"] != row["ueId"] or peer.get("pduSessionId") != row.get("pduSessionId"):
            continue
        rate = peer.get("offeredBps")
        direction = rate_direction(peer.get("direction"))
        if not rate or not direction:
            continue
        offered[direction] += rate * (UDP_PAYLOAD + UDP_HEADER) / UDP_PAYLOAD
        spacing = (peer.get("echoProfile") or {}).get("intervalMs")
        if spacing:
            echo += ECHO_PACKET_BYTES * 8 * 1000 / spacing
    return max(1, ceil((max(offered.values()) + echo) * AMBR_HEADROOM / 1000))


async def session_rates(row, supi, action):
    payload = dict(
        phase="direct",
        identity=dict(supi=supi, sessionId=row["pduSessionId"]),
        ratesKbps={"ul": action["uplinkKbps"], "dl": action["downlinkKbps"]},
    )

    def write():
        response = decision_readback.smf_exchange(payload)
        if response.get("error") or response.get("afterAmbrKbps") != payload["ratesKbps"]:
            raise RuntimeError(response.get("error") or "AMBR readback differs")
        before = response.get("beforeAmbrKbps") or {}
        if any(type(before.get(k)) is not int for k in ("ul", "dl")):
            raise RuntimeError("SMF did not return both pre-change AMBR rates")
        return dict(response, pduSessionId=row["pduSessionId"], readbackAt=time.time())

    task = asyncio.create_task(asyncio.to_thread(write))
    try:
        return await asyncio.shield(task)
    finally:
        await task


class DecisionActions:
    def __init__(self, context, config):
        self.context = context
        self.config = config
        self.cache = context.kube_cache

    async def scale(self, action, run=None):
        spec = self.config["kubernetes_scale"]
        # The action names the core component (or its NF type); the Deployment is the one the commission recorded for it.
        component, count = action["deployment"], action["replicas"]
        entry = spec["deployments"].get(component)
        if not isinstance(entry, dict) or not entry.get("deployment") or type(count) is not int or not spec.get("min_replicas", 1) <= count <= spec.get(
            "max_replicas", 3
        ):
            raise ActionRejected("Invalid Deployment or replica count")
        name = entry["deployment"]
        refusal = scale_rejection(entry.get("nfType"))
        if refusal:
            raise ActionRejected(refusal)
        if self.cache.get("Deployment", name) is None:
            raise ActionRejected(f"Deployment {name} of component {component} does not exist")
        async with self.context.resource_locks.hold("deployment:" + name), AsyncExitStack() as claims:
            recovery = action.get("kind") == "scale_nf" and action.get("recovery")
            if recovery:
                direct = self.context.round_coordinator.direct
                snapshot = await asyncio.to_thread(direct.store.current, run)
                decisions = (snapshot or {}).get("aiDecisions") or []
                if count < 1 or not decisions or decisions[-1].get("phase") != "applying" or decisions[-1].get("choice") != action:
                    raise ActionRejected("No active replica recovery in this round")
            previous = self.cache.get("Deployment", name) or {}
            prior = dict(previous.get("metadata") or {})
            before = dict(
                replicas=(previous.get("spec") or {}).get("replicas"),
                readyReplicas=(previous.get("status") or {}).get("readyReplicas") or 0,
            )
            guard = []
            if action.get("kind") == "scale_nf":
                expected = count + 1 if recovery else count - 1
                if before["replicas"] != expected or before["readyReplicas"] != expected:
                    raise ActionRejected("Deployment changed before scale")
                if recovery and not owns_replica(decisions[:-1], component, name, previous):
                    raise ActionRejected("This round does not own an extra replica")
                guard = [f"--current-replicas={expected}"]
                if not recovery:
                    template = (previous.get("spec") or {}).get("template") or {}
                    site = site_of(template)
                    try:
                        need = spec_requests(template["spec"])
                    except (KeyError, ValueError) as error:
                        raise ActionRejected(f"The requests of {component} are unknown: {error}") from None
                    ahead = claims.enter_context(self.context.resource_locks.claim(f"site:{site}", (0, *need)))
                    full = room(with_claims(self.site_budget(()), site, ahead), site, *need)
                    if full:
                        raise ActionRejected(full)
            agent_gateway.begin_write()
            await decision_readback.scale(self.cache.client, name, count, prior, before["replicas"], guard, SCALE_TIMEOUTS)

            def converged(cache):
                obj = cache.get("Deployment", name)
                if not obj:
                    return False
                status = obj.get("status", {})
                return (
                    obj["spec"]["replicas"] == count
                    and status.get("observedGeneration", 0) >= obj["metadata"]["generation"]
                    and all(
                        status.get(key, 0) == count
                        for key in ("replicas", "updatedReplicas", "readyReplicas")
                    )
                )

            with operation_step(f"deployment-ready {name}"):
                await self.cache.wait_for(converged, spec.get("ready_timeout_seconds", 120))
            # Read back what the Deployment reports, not the requested count.
            obj = self.cache.get("Deployment", name) or {}
            status = obj.get("status") or {}
            meta = obj.get("metadata") or {}
            # A replacement or an intervening rollout cannot establish ownership of a new replica.
            unchanged = (prior.get("uid") == meta.get("uid") and prior.get("generation") is not None
                         and meta.get("generation") == prior["generation"] + 1)
            after = dict(replicas=status.get("replicas"), readyReplicas=status.get("readyReplicas") or 0)
            return dict(component=component, deployment=name, readyReplicas=after["readyReplicas"], before=before, after=after,
                        uid=meta.get("uid") if unchanged else None, generation=meta.get("generation"))

    def pod_state(self, uid):
        """{uid, name, node} of the Pod with this uid from the watch; node/name None when it is gone, None without a uid."""
        if not uid:
            return None
        pod = next((p for p in self.cache.list("Pod") if p["metadata"].get("uid") == uid), None)
        return dict(uid=uid, name=pod["metadata"]["name"] if pod else None,
                    node=(pod["spec"].get("nodeName") if pod else None))

    def readback(self, row):
        return dict(
            uePod=self.pod_state(row.get("podUid")),
            applicationPod=self.pod_state(row.get("applicationPodUid")),
            applicationSite=row.get("applicationSite"),
            actualGnbId=row.get("actualGnbId"),
            pduSessionId=row.get("pduSessionId"),
            trafficStarted=row.get("trafficStarted"),
        )

    def upf_registry(self):
        registry = registry_for(self.context)
        if registry is None:
            raise ActionRejected("The city declares no UPF slots")
        return registry

    def default_upf(self):
        return self.context.bootstrap_commission.compiled["bootstrap"]["upf"]["name"]

    def site_budget(self, rows, without=None):
        """The admission budget of every site now; `without` leaves out a slot that is about to be deployed."""
        registry = registry_for(self.context)
        slots = registry.view() if registry is not None else {}
        return context_view(self.context, {k: v for k, v in slots.items() if k != without}, rows)

    async def reserve_move(self, run, claims, site, moving, rows):
        """(budget, rows) for moving these rows' applications to `site`. What they need stays claimed until the action ends,
        and both are read after the claim, so two actions that only fit one at a time cannot both see room."""
        ahead = claims.enter_context(self.context.resource_locks.claim(
            "site:" + site, moving_need(self.site_budget(rows), moving, site)))
        current = await asyncio.to_thread(self.context.round_coordinator.direct.store.current, run)
        rows = current["startupReceipt"]["demands"]
        return with_claims(self.site_budget(rows), site, ahead), rows

    async def deploy_upf(self, action, operation):
        registry = self.upf_registry()
        try:
            slot = registry.slot(action["slot"])
            budget = self.site_budget((), without=slot["id"])
            need = budget["slotNeed"].get(slot["id"]) or (None, None)
            with self.context.resource_locks.claim("site:" + slot["site"], (0, *need)) as ahead:
                full = room(with_claims(budget, slot["site"], ahead), slot["site"], *need)
                if full:
                    raise ActionRejected(full)
                return await registry.deploy(slot["id"], operation)
        except UpfSlotRejected as error:
            raise ActionRejected(str(error)) from None

    async def drain_upf(self, run, body, action, operation):
        registry, slot, shared = self.upf_registry(), action["slot"], self.default_upf()
        direct = self.context.round_coordinator.direct

        async def check_owners(state):
            # Called under the slot lock against the same SMF version as the selection write.
            current = await asyncio.to_thread(direct.store.current, run)
            protected = protected_ues(body, current)
            if not protected:
                return
            bindings = self.context.city_bootstrap.bindings
            listed = state.get("sessions")
            if (not isinstance(listed, list) or state.get("inflight_session_keys")
                    or len(state.get("active_session_keys") or ()) > len(listed)
                    or not protected.issubset(bindings)):
                raise ContinuityConflict("Cannot confirm protected UPF membership")
            by_supi = {b[1].supi: ue for ue, b in bindings.items()}
            owners = [by_supi.get(s.get("supi")) if isinstance(s, dict) else None for s in listed]
            if None in owners or interrupts("drain_upf", protected, rows=current["startupReceipt"]["demands"],
                                            slot=slot, owners=owners):
                raise ContinuityConflict("Draining this UPF may interrupt a protected UE")

        async def sessions():
            current = await asyncio.to_thread(direct.store.current, run)
            owners = {}
            for r in current["startupReceipt"]["demands"]:
                if r.get("upfId") == slot and r.get("state") != "failed":
                    owners.setdefault(r["ueId"], r["demandId"])
            return sorted(owners.values())

        moved = set()

        async def move(demand_id):
            await self.execute(run, body, dict(kind="steer_session", demandId=demand_id, upf=shared), operation)
            moved.add(demand_id)

        async def release(leftovers):
            """Free the sessions of the SMF listing that no demand on the slot accounts for: the sessions of residents
            left over from an earlier scenario (idle) and, rarely, a round UE the SMF still places here."""
            by_supi = {b[1].supi: ue for ue, b in self.context.city_bootstrap.bindings.items()}
            current = await asyncio.to_thread(direct.store.current, run)
            by_ue = {}
            for r in current["startupReceipt"]["demands"]:
                by_ue.setdefault(r["ueId"], []).append(r)
            outcomes, seen = [], set()
            for listed in leftovers:
                supi = listed.get("supi")
                ue = by_supi.get(supi)
                if ue is None:  # not a resident of this city: nothing here may touch it
                    if supi not in seen:
                        outcomes.append(dict(supi=supi, ok=False, error="no resident UE has this supi"))
                    seen.add(supi)
                    continue
                if ue in seen or any(r["demandId"] in moved for r in by_ue.get(ue, [])):
                    continue
                seen.add(ue)
                started = time.monotonic()
                live = [r for r in by_ue.get(ue, []) if r.get("state") != "failed"]
                try:
                    if live:  # a UE of the round goes the ordinary steer way
                        await move(live[0]["demandId"])
                    else:
                        await self.release_idle(ue, run, body)
                    outcomes.append(dict(ueId=ue, supi=supi, ok=True, via="steer" if live else "reattach",
                                         seconds=round(time.monotonic() - started, 3)))
                except Exception as error:
                    outcomes.append(dict(ueId=ue, supi=supi, ok=False, error=(str(error) or type(error).__name__)[:200]))
            return outcomes

        # The SMF poll for empty sessions may use what is left of the action's deadline, less a margin for the removal.
        budget = DRAIN_POLL_SECONDS
        deadline = getattr(self, "deadline", None)
        if deadline is not None and deadline.when() is not None:
            budget = max(0.0, deadline.when() - asyncio.get_running_loop().time() - DRAIN_REMOVAL_MARGIN)
        try:
            guard = dict(check_owners=check_owners) if body.get("intentContract") or body.get("demandContext") else {}
            return await registry.drain(slot, operation, sessions=sessions, move=move, budget=budget, release=release, **guard)
        except UpfSlotRejected as error:
            raise ActionRejected(str(error)) from None

    async def release_idle(self, ue, run, body):
        """Release the PDU session of a resident UE that has no demand now. The UE control has no release command, so the UE
        is re-attached to the gNB it is on (the existing reestablish path): its old registration ends, the SMF drops the
        session, and the UE comes back registered without a session; the next scenario's setup creates its PDU session
        through the ordinary placement, i.e. on the shared UPF."""
        resident = self.context.city_bootstrap.residents.get(ue) or {}
        cell = next((c for c in deployed_gnb_cells(serving_topology(self.context)) if c["id"] == resident.get("servingGnbId")), None)
        if cell is None or resident.get("state") != "registered":
            raise RuntimeError(f"{ue} has no registered resident on a deployed gNB")
        async with self.context.resource_locks.hold("ue:" + ue, timeout=None):
            current = await asyncio.to_thread(self.context.round_coordinator.direct.store.current, run)
            if ue in protected_ues(body, current):
                raise ContinuityConflict("The resident UE requires uninterrupted service")
            await self.context.city_bootstrap.reattach(ue, cell, resident["podUid"])

    def steer_destination(self, row, action, ue_rows, all_rows, budget=None):
        """(UPF, {demandId: application site}) of a steer_session; ActionRejected (nothing written) when it may not.

        The UE's applications move to the target UPF's site, or back to their default site when the target is the shared
        UPF. A slot's site must allow applications (admissionBudget.maxApplicationInstances) and have room for them; with
        budget (site_budget.budget_view) their Pod requests must also fit the site's CPU and memory budget."""
        registry, target = self.upf_registry(), action["upf"]
        if row.get("state") == "failed" and not action.get("rollback"):  # a rollback runs because the failed start marked the row
            raise ActionRejected(f"demand {row['demandId']} has failed")
        if target == row.get("upfId"):
            raise ActionRejected(f"The UE already uses {target}")
        view = registry.view()
        if target != self.default_upf() and not (target in view and view[target]["accepting"] and target in registry.targets):
            raise ActionRejected(f"UPF {target} is not accepting sessions")
        city = self.context.bootstrap_commission.compiled["city"]
        central = self.context.bootstrap_commission.compiled["bootstrap"].get("centralSiteId")
        plan = {}
        if target == self.default_upf():
            plan = {k: (r.get("defaultApplicationSite") or central) for k, r in ue_rows.items() if r.get("applicationSite")}
            missing = sorted({s for s in plan.values() if s not in (city.get("sites") or {})})
            if missing:
                raise ActionRejected(f"No site {missing[0]} to move the applications back to")
        else:
            site = view[target]["site"]
            maximum = (((city.get("sites") or {}).get(site) or {}).get("admissionBudget") or {}).get("maxApplicationInstances") or 0
            plan = {k: site for k, r in ue_rows.items() if r.get("applicationSite")}
            need = sum(1 for k, r in ue_rows.items() if k in plan and r["applicationSite"] != site)
            used = sum(1 for r in all_rows if r.get("applicationSite") == site)
            if need and maximum <= 0:
                raise ActionRejected(f"Site {site} allows no application")
            if need and maximum - used < need:
                raise ActionRejected(f"Site {site} has {maximum - used} free application places, {need} needed")
            if need and budget is not None:
                full = move_room(budget, site, list(ue_rows.values()))
                if full:
                    raise ActionRejected(full)
        return target, plan

    async def execute(self, run, body, action, operation=None):
        """The only way a chosen change is written: one gateway call per action. The moves of a drain and the steer back of a
        failed steer are calls of their own under it.

        operation = the id of the decision that chose the action: it runs once, a resend gets the recorded readback. The moves
        of a drain carry the drain's id and run under its claim."""
        kind = action.get("kind") if isinstance(action, dict) else None
        name = kind if isinstance(kind, str) and kind in ACTION_FIELDS else "invalid"  # a made-up kind is not reported
        with agent_gateway.call("action", name, roundId=run) as gate:
            try:
                if name == "invalid":
                    check_fields(action)  # refuses it here, where nothing has read the action yet; run_action checks the rest
                if action.get("rollback"):  # only _execute may compensate; the mark lifts checks of a normal steer
                    raise ActionRejected("A rollback cannot be requested")
                if operation and gate.parent is None:
                    state, detail = await asyncio.to_thread(self.context.round_coordinator.direct.store.claim_execution,
                                                            run, operation, action)
                    if state == "applied":
                        gate.settle("cache_hit", "operation_repeated")
                        return detail
                    if state != "claimed":
                        if state == "paused":
                            raise ActionRejected("Round control is paused")
                        if detail == "evidence_expired":
                            raise agent_gateway.EvidenceExpired("Decision evidence expired before claim")
                        gate.settle("denied", "operation_repeated")
                        raise OperationRepeated(f"Operation {operation} is not run: {detail}")
                    gate.expires_at = detail
                return await self._execute(run, body, action, operation)
            except agent_gateway.EvidenceExpired as error:
                gate.settle("denied", error.code)
                raise
            except ContinuityConflict:
                gate.settle("denied", "action_rejected")
                raise
            except ActionRejected:
                gate.settle("denied", "action_rejected")
                raise

    async def _execute(self, run, body, action, operation):
        """Run one action. A steer_session that failed after the UE had registered anew leaves the session on the wrong
        UPF; the compensation that steers it back runs here, after run_action has released the UE lock (the lock is an
        asyncio.Lock, not reentrant, so a nested execute inside the lock would wait on itself forever). It runs once: the
        compensating steer carries rollback=True and is never compensated itself."""
        operation = operation or f"{run}:{uuid4().hex[:12]}"
        try:
            return await self.run_action(run, body, action, operation)
        except Exception as error:
            back = getattr(error, "steer_back", None)
            if action["kind"] != "steer_session" or action.get("rollback") or back is None:
                raise
            compensation = error.compensation = dict(kind="steer_session", operationId=operation, status="blocked",
                                                     demandId=action["demandId"], upf=back["upf"])
            if run in self.context.round_coordinator.direct.stopping:
                raise
            steer = dict(kind="steer_session", demandId=action["demandId"], upf=back["upf"], rollback=True)
            # The steer back has its own time. The caller of a top-level steer_session sets steer_back_window and the action
            # deadline it holds is pushed out to cover it (the first part stayed within the action's own limit, as before);
            # the inner limit fires first, so the original error and its notes are kept instead of a bare TimeoutError. A steer
            # inside a drain has no window: it runs within what the drain's deadline has left.
            window = getattr(self, "steer_back_window", None)
            outer = getattr(self, "deadline", None)
            if window and outer is not None:
                # A Timeout that is expiring (or expired) cannot be moved (reschedule raises RuntimeError); then there is no
                # time to steer back, and the original error must not be replaced by that RuntimeError.
                extended = False
                if not outer.expired():
                    try:
                        now = asyncio.get_running_loop().time()
                        outer.reschedule(max(outer.when() or 0, now + window + STEER_BACK_MARGIN))  # never shortens a longer limit
                        extended = True
                    except RuntimeError:
                        pass
                if not extended:
                    error.add_note(f"no time left to steer the session back to {back['upf']}, the next round repairs it")
                    raise
            try:
                async with asyncio.timeout(window) as limit:
                    with agent_gateway.call("action", "steer_session", rollback=True, roundId=run):
                        compensation["status"] = "failed"
                        result = await self.run_action(run, body, steer, operation, restore=back)
                        if not decision_readback.confirmed(steer, result):
                            raise RuntimeError("SMF did not confirm the original UPF")
                        compensation.update(status="restored", checkedAt=time.time(), smfSelected=result["upf"]["smfSelected"])
            except asyncio.CancelledError:
                error.add_note(f"steering the session back to {back['upf']} was cancelled, the next round repairs it")
                raise
            except TimeoutError as back_error:
                if not limit.expired():  # a timeout of the steer's own (kubectl ...) is a failure like the others
                    LOG.warning("steering %s back to %s failed: %s", action["demandId"], back["upf"], back_error)
                    error.add_note(f"partial: steering the session back to {back['upf']} failed: {back_error or 'timed out'}; "
                                   "the session and the applications are left as they are, the next round repairs them")
                else:
                    LOG.warning("steering %s back to %s timed out after %s s", action["demandId"], back["upf"], window)
                    error.add_note(f"steering the session back to {back['upf']} timed out after {window} s, the next round repairs it")
            except Exception as back_error:
                LOG.warning("steering %s back to %s failed: %s", action["demandId"], back["upf"], back_error)
                reason = " ".join(filter(None, (str(back_error) or type(back_error).__name__, *getattr(back_error, "__notes__", ()))))
                error.add_note(f"partial: steering the session back to {back['upf']} failed: {reason}; "
                               "the session and the applications are left as they are, the next round repairs them")
            else:
                error.add_note(f"the session was steered back to {back['upf']}")
            raise

    async def run_action(self, run, body, action, operation, *, restore=None):
        check_fields(action)
        kind = action["kind"]
        if kind == "deploy_gnb":
            if action["facility"] not in candidates(self.context):
                raise ActionRejected(f"{action['facility']} is not a gNB this city can deploy")
            cell = candidates(self.context)[action["facility"]].get("id", action["facility"])
            if any(c["id"] == cell for c in deployed_gnb_cells(serving_topology(self.context))):
                raise ActionRejected(f"gNB {cell} already serves")
            return await deploy(self.context, run, action["facility"])
        if kind == "scale_nf":
            return await self.scale(action, run)
        if kind == "deploy_upf":
            return await self.deploy_upf(action, operation)
        if kind == "drain_upf":
            return await self.drain_upf(run, body, action, operation)
        direct = self.context.round_coordinator.direct
        definition = msgspec.convert(body["cityScenarioDefinition"], type=ScenarioDefinition)
        demands = {d.demand_id: d for d in definition.demands}
        # The UE and its session follow from the round's own submission and rows; an action only names a demand of this round.
        if getattr(definition, "scenario_run_id", run) != run:
            raise ActionRejected("The submission belongs to another round")
        demand = demands.get(action["demandId"])
        participant = next((p for p in definition.participants if demand and p.ue_id == demand.ue_id), None)
        if participant is None:
            raise ActionRejected(f"demand {action['demandId']} is not part of this round")
        ue = demand.ue_id
        outside = [k for k in action.get("protects") or () if k not in demands or demands[k].ue_id == ue]
        if outside:
            raise ActionRejected(f"{outside[0]} is not another UE's demand of this round")
        async with self.context.resource_locks.hold("ue:" + ue, timeout=None), AsyncExitStack() as claims:
            current = await asyncio.to_thread(direct.store.current, run)
            if current["stage"] != "running" or run in direct.stopping:
                raise RuntimeError("Round has ended")
            if not restore and interrupts(kind, protected_ues(body, current), ue):
                raise ContinuityConflict("The UE requires uninterrupted service")
            rows = {r["demandId"]: r for r in current["startupReceipt"]["demands"] if r["ueId"] == ue}
            row = rows.get(demand.demand_id)
            if row is None or any(k not in demands or demands[k].ue_id != ue for k in rows):
                raise ActionRejected(f"the records of {ue} do not match this round's submission")
            if action.get("rollback"):
                if (not restore or restore["operation"] != operation or restore["upf"] != action["upf"]
                        or restore["basis"] != _restore_basis(rows)):
                    raise ActionRejected("The failed move no longer owns this UE path")
            chosen, planned = getattr(self, "basis", None) or (None, None)
            registry = registry_for(self.context) if chosen is action else None  # not for the moves of a drain or a steer back
            unmet = unmet_precondition(kind, action, row) or (chosen is action and basis_change(planned, action_basis(
                action, current["startupReceipt"]["demands"], registry.view() if registry is not None else {})))
            if unmet:
                raise ActionRejected(unmet)
            config = await asyncio.to_thread(self.context.city_observation_configuration.scenario_resources)

            def resources(r):
                return DemandResources(self.context, run, demands[r["demandId"]], participant, r, config)

            async def save(r, **fields):
                await direct.save(run, r["demandId"], **fields)
                r.update(fields)

            async def stop(r):
                await direct.stop_monitor(run, r["demandId"])
                with operation_step("traffic-stop"):
                    await ScenarioJob(self.cache, r, run).stop()
                await save(
                    r,
                    state="traffic-stopped",
                    trafficStarted=False,
                    trafficStopped=True,
                    trafficLaunchPending=False,
                    receiverVerified=False,
                    measurementError=None,
                )

            async def apply_latency(r):
                if not r.get("latencyApplied") or r.get("latencyReleased"):
                    latency = ScenarioLatency(self.context, direct.store, run)
                    if latency.enabled:
                        with operation_step("latency-applied"):
                            targets = latency.targets(r)
                            await save(r, latencyTargets=targets, latencyReleased=False, latencyApplied=False)
                            await latency.reconcile(targets)
                            await save(r, latencyApplied=True)

            async def start(r):
                # The tc re-apply takes a minute on a loaded host (tc-read / tc-apply retries on several Pods) and used to
                # run first, so a re-attached UE sent and measured nothing until it was done. It now runs beside the
                # traffic start; the action still ends only when both have, so appliedAt (which fences the "after" window)
                # is after the shaping and samples taken before it never count as post-action evidence.
                shaping = asyncio.create_task(apply_latency(r))
                try:
                    job = ScenarioJob(self.cache, r, run)
                    await save(r, trafficLaunchPending=True)
                    with operation_step("traffic-started"):
                        await save(r, **await job.start(), trafficStopped=False)
                    with operation_step("traffic-active"):
                        try:
                            verified = await job.first_interval()
                        except Exception as error:
                            # A stop request tears the UE Pods down under this wait: that is the stop, not a UE failure.
                            if run not in direct.stopping:
                                await save(r, state="failed", step="traffic-active", receiverVerified=False,
                                           reason=f"traffic-active: {error}")
                            raise
                        # step is cleared too: a start that works after an earlier failed one (the steer back) must not keep it.
                        await save(r, state="traffic-active", step=None, reason=None, resumeTraffic=False, **verified)
                    direct.monitor(run, r)
                except BaseException:
                    shaping.cancel()
                    await asyncio.gather(shaping, return_exceptions=True)
                    raise
                await shaping

            async def remove_app(r):
                with operation_step("application-remove"):
                    await self.remove_application(run, r)
                await save(
                    r,
                    applicationPodUid=None,
                    applicationServiceUid=None,
                    applicationReady=False,
                    state="application-removed",
                )

            async def place_app(r, member, site, node):
                await save(r, applicationSite=site, applicationNode=node)
                for resource in ("Pod", "Service"):
                    with operation_step("application-" + resource.lower()):
                        await save(r, **await member.create(resource))
                with operation_step("application-ready"):
                    ready = await member.ready()
                if ready["applicationSite"] != site or ready["applicationNode"] != node:
                    raise RuntimeError("Application Pod readback differs from requested site or node")
                await save(r, **ready, state="application-ready")
                if r.get("latencyApplied") and not r.get("latencyReleased"):
                    # The UPF-to-application delay follows the application: re-plan n6 for the new Pod IP/site.
                    latency = ScenarioLatency(self.context, direct.store, run)
                    if latency.enabled:
                        with operation_step("latency-app-segment"):
                            targets = latency.targets(r)
                            await save(r, latencyTargets=targets)
                            await latency.reconcile(targets)

            ops = resources(row)
            before = self.readback(row)
            if kind == "update_qos":
                binding = self.context.city_bootstrap.bindings[ue][1]
                # Re-validated against the live rows: the model's schema only knew the floors at decision time.
                floor = minimum_ambr(row, rows.values())
                if action.get("restrict"):
                    # Restrict mode lowers the session below its floor on purpose; which session may be restricted (priority,
                    # shared overloaded cell) is checked when the candidate is built and again by validate(), not here.
                    low, high = MIN_RESTRICT_KBPS, floor - 1
                else:
                    low, high = floor, AMBR_CEILING_KBPS
                if floor > AMBR_CEILING_KBPS or any(
                    type(action[k]) is not int or not low <= action[k] <= high
                    for k in ("uplinkKbps", "downlinkKbps")
                ):
                    raise ActionRejected(f"Session AMBR must be between {low} and {high} kbps")
                # Noted before it is sent: the session keeps this QER after the round, and the note is how it is put back.
                agent_gateway.begin_write()
                overrides_for(self.context).note(ue, row["pduSessionId"], action["uplinkKbps"])
                return dict(await session_rates(row, binding.supi, action), minimumAmbrKbps=floor)
            if kind == "start_service_flows":
                agent_gateway.begin_write()
                await start(row)
            elif kind == "stop_service_flows":
                agent_gateway.begin_write()
                await stop(row)
                await save(row, resumeTraffic=False)
            elif kind in ("remove_application", "place_application"):
                restart = row.get("resumeTraffic") or (
                    row.get("trafficStarted") and not row.get("trafficStopped")
                )
                site = action.get("site")
                if kind == "place_application":
                    try:
                        node = self.site_node(ops, site)
                    except ValueError as error:  # unknown site or no node there; nothing was written yet
                        raise ActionRejected(str(error)) from None
                    budget, _ = await self.reserve_move(run, claims, site, [row], current["startupReceipt"]["demands"])
                    full = move_room(budget, site, [row])
                    if full:
                        raise ActionRejected(full)
                agent_gateway.begin_write()
                await save(row, resumeTraffic=bool(restart and site))
                if restart:
                    await stop(row)
                await remove_app(row)
                if kind == "remove_application" and row.get("latencyApplied") and not row.get("latencyReleased"):
                    # The application's tc class on the UPF n6 interface outlives its Pod: reconcile now that the row no longer
                    # lists a ready application, which removes the class.
                    latency = ScenarioLatency(self.context, direct.store, run)
                    if latency.enabled:
                        with operation_step("latency-app-release"):
                            await latency.reconcile(row.get("latencyTargets", []))
                if kind == "place_application":
                    await place_app(row, ops, site, node)
                    if restart:
                        await start(row)
            elif kind in ("reattach_ue", "reestablish_sessions", "steer_session"):
                upf_before = row.get("upfId")
                app_before = {k: r.get("applicationSite") for k, r in rows.items()}
                upf_target, app_plan = None, {}
                if kind == "steer_session":
                    every = current["startupReceipt"]["demands"]
                    upf_target, app_plan = self.steer_destination(row, action, rows, every, self.site_budget(every))
                    if restore and app_plan != restore["sites"]:
                        raise ActionRejected("Steering back would change the original application placement")
                    for site in sorted(set(app_plan.values())):
                        moving = [r for k, r in rows.items() if app_plan.get(k) == site]
                        budget, every = await self.reserve_move(run, claims, site, moving, every)
                        self.steer_destination(row, action, rows, every, budget)  # again: the room is ours only now
                if upf_target and upf_target != self.default_upf():
                    try:
                        await self.upf_registry().require_ready(upf_target)
                    except UpfSlotRejected as error:
                        raise ActionRejected(str(error)) from None
                moved_apps = []  # (row, site it came from) of every application this action took away from its site
                destination = action.get("gnb") or row.get("actualGnbId") or row["expectedGnbId"]
                ops.target = next((c for c in ops.cells if c["id"] == destination), None)
                if ops.target is None:
                    raise ActionRejected(f"gNB {destination} is not deployed")
                if any(demands[k].service_id not in ops.target["serviceIds"] for k in rows):
                    raise ActionRejected("Target gNB cannot serve every demand for " + ue)
                if kind == "reattach_ue" and row.get("actualGnbId") == destination:
                    raise ActionRejected("UE already uses the requested gNB")
                active = [
                    r
                    for r in rows.values()
                    if r.get("resumeTraffic") or (r.get("trafficStarted") and not r.get("trafficStopped"))
                ]
                agent_gateway.begin_write()
                moved_at = time.monotonic()
                release = None
                registered = False  # the UE registered anew: its old session is gone
                try:
                    latency = ScenarioLatency(self.context, direct.store, run)

                    async def stop_active(r):
                        await save(r, resumeTraffic=True)
                        with logged_step("traffic-stop", context_text(run, r)):
                            await stop(r)

                    async def release_latency():
                        # The old tc shaping (gNB/UPF classes for the UE's old address) is released beside the traffic
                        # stop and the deregistration instead of before them; the new shaping is applied only after both
                        # (start() -> apply_latency), so nothing is shaped from stale state. Samples taken inside the
                        # action window never count as before/after evidence, so the brief unshaped stretch is not judged.
                        for r in rows.values():
                            await save(r, latencyReleased=True)
                        for r in rows.values():
                            try:
                                with logged_step("latency-release", context_text(run, r)):
                                    await latency.reconcile(r.get("latencyTargets", []))
                            except KubectlError as error:
                                # The re-attach replaces the UE Pod beside this release: shaping inside a Pod that is already
                                # gone needs no release, so a NotFound / container-not-found answer is the expected outcome.
                                if not any(k in str(error).lower() for k in ("notfound", "not found")):
                                    raise
                                LOG.info("latency-release of %s skipped, its Pod is already gone: %s", r["demandId"], str(error)[:200])

                    release = asyncio.create_task(release_latency())
                    await asyncio.gather(*(stop_active(r) for r in active))
                    LOG.info("reattach %s: traffic stopped %.1fs after the action began [%s]", ue,
                             time.monotonic() - moved_at, context_text(run, row))
                    if app_plan:
                        # The applications follow the UPF: without them beside it the UPF-to-application segment would
                        # cost more than the move saves. Done with the traffic stopped and before the re-registration.
                        await release
                        for r in rows.values():
                            site = app_plan.get(r["demandId"])
                            if not site or r.get("applicationSite") == site:
                                continue
                            moved_apps.append((r, r["applicationSite"]))
                            if not r.get("defaultApplicationSite"):
                                await save(r, defaultApplicationSite=r["applicationSite"])
                            member = resources(r)
                            node = self.site_node(member, site)
                            with logged_step("application-move", context_text(run, r)):
                                await remove_app(r)
                                await place_app(r, member, site, node)
                    try:
                        with logged_step("reattach", context_text(run, row)):
                            replacement = await ops.reattach()
                    except (Exception, asyncio.CancelledError):
                        await asyncio.gather(release, return_exceptions=True)
                        resident = ops.resident_readback()
                        for r in rows.values():
                            await save(r, **resident, pduEstablished=bool(r.get("pduEstablished")
                                       and r.get("podUid") == resident["podUid"] and resident["registered"]))
                        raise
                    registered = True
                    await release
                    LOG.info("reattach %s: traffic stopped, tc released and re-registered %.1fs after the action began [%s]",
                             ue, time.monotonic() - moved_at, context_text(run, row))
                    nonce = "pdu-" + uuid4().hex
                    for r in rows.values():
                        await save(r, **replacement, pduEstablished=False, expectedGnbId=destination,
                                   sessionOperationId=nonce)
                    for r in rows.values():
                        member = resources(r)
                        member.target = ops.target
                        with logged_step("placement", context_text(run, r)):
                            await save(r, **await member.placement())
                            if upf_target:
                                # The placement picked the default UPF; the UE's sessions go to the chosen one, which
                                # select_upf then names to the SMF before NAS.
                                await save(r, upfId=upf_target)
                        with logged_step("pdu-selection", context_text(run, r)):
                            await save(r, **await member.select_upf())
                        with logged_step("session-active", context_text(run, r)):
                            await save(r, **await member.session())
                            if upf_target and r.get("upfId") != upf_target:
                                raise RuntimeError(f"The SMF selected {r.get('upfId')} for {ue}, not {upf_target}")
                        if r in active:
                            await start(r)
                except BaseException as error:
                    if release is not None and not release.done():
                        release.cancel()
                        await asyncio.gather(release, return_exceptions=True)
                    # The compensating steer (rollback=True) is itself never compensated: its failure takes the old path below.
                    back = (upf_before
                            if kind == "steer_session" and registered and isinstance(error, Exception) and not action.get("rollback")
                            else None)
                    # back == row["upfId"] is not "the session is already on back": a failure before the placement leaves the
                    # row at its old value. Either way nothing is steered back and the old path below runs, as before.
                    if back is not None and back not in (upf_target, row.get("upfId")):
                        try:
                            # Would the steer back be accepted now (site room, budget, target accepting)? Asked here, inside
                            # the lock and before anything is skipped, so a refusal still gets the old path below.
                            fresh = await asyncio.to_thread(direct.store.current, run)
                            inverse = dict(kind="steer_session", demandId=row["demandId"], upf=back, rollback=True)
                            members = {r["demandId"]: r for r in fresh["startupReceipt"]["demands"] if r["ueId"] == ue}
                            self.steer_destination(
                                row, inverse, members,
                                fresh["startupReceipt"]["demands"], self.site_budget(fresh["startupReceipt"]["demands"]))
                            basis = _restore_basis(members)
                        except Exception as rejected:  # a refusal, or anything else the check trips on: not steered back either way
                            error.compensation = dict(kind="steer_session", operationId=operation, status="blocked",
                                                      demandId=row["demandId"], upf=back)
                            error.add_note(f"the session cannot be steered back to {back}: "
                                           f"{type(rejected).__name__}: {rejected}" if not isinstance(rejected, ActionRejected)
                                           else f"the session cannot be steered back to {back}: {rejected}")
                        else:
                            # The session left upf_before. execute() steers it back once this call has released the UE
                            # lock; that steer also moves the applications to the site of the UPF it returns to, so they are
                            # neither moved back nor is the traffic resumed here.
                            error.steer_back = dict(upf=back, operation=operation, basis=basis,
                                                    sites={k: v for k, v in app_before.items() if v})
                            raise
                    if moved_apps:
                        # applied=None / partial: the applications may be on the new site while the session is not on the
                        # new UPF. A plain failure puts them back; a cancellation (the action's time ran out) cannot, so it is
                        # reported and the next round repairs it (place_application / steer_session per demand).
                        stranded = []
                        for r, old in reversed(moved_apps if isinstance(error, Exception) else []):
                            try:
                                member = resources(r)
                                node = self.site_node(member, old)
                                with agent_gateway.call("action", "place_application", rollback=True, roundId=run):
                                    await remove_app(r)
                                    await place_app(r, member, old, node)
                            except Exception as back_error:
                                LOG.warning("moving the application of %s back to %s failed: %s", r["demandId"], old, back_error)
                        stranded = [f"{r['demandId']} at {r['applicationSite']} (was {old})" for r, old in moved_apps
                                    if r.get("applicationSite") != old]
                        error.add_note("partial: applications left on the new site, the next round repairs them: " + ", ".join(stranded)
                                       if stranded else "the applications were moved back to their sites after the failure")
                    if not isinstance(error, Exception):
                        raise
                    # The UE's traffic was stopped for the move; if its PDU session is still up (the failure came
                    # before the replacement Pod or in a latency step), put the traffic back instead of leaving the
                    # UE silent. A failure inside the new registration cannot be resumed here and is only recorded.
                    for r in active:
                        if r.get("pduEstablished") and r.get("trafficStopped") and run not in direct.stopping:
                            try:
                                with agent_gateway.call("action", "start_service_flows", rollback=True, roundId=run):
                                    await start(r)
                            except Exception as resume_error:
                                LOG.warning("traffic resume after failed %s of %s: %s", kind, r["demandId"], resume_error)
                    raise
            steered = dict(upf=dict(before=upf_before, after=row.get("upfId"), requested=upf_target,
                                    smfSelected=row.get("upfId")),
                           applicationSiteChange=dict(before=app_before.get(row["demandId"]), after=row.get("applicationSite")),
                           applications={k: dict(before=app_before.get(k), after=r.get("applicationSite"))
                                         for k, r in rows.items()}) if kind == "steer_session" else {}
            return dict(
                **steered,
                demandId=row["demandId"],
                ueId=ue,
                state=row["state"],
                podUid=row.get("podUid"),
                applicationPodUid=row.get("applicationPodUid"),
                applicationSite=row.get("applicationSite"),
                actualGnbId=row.get("actualGnbId"),
                pduSessionId=row.get("pduSessionId"),
                trafficStarted=row.get("trafficStarted"),
                before=before,
                after=self.readback(row),
            )

    def site_node(self, ops, site):
        city = ops.commission.compiled["city"]
        if site not in city["sites"]:
            raise ValueError("Unknown application site")
        selector = city.get("placement", {})
        if selector.get("mode") == "colocated":
            nodes = self.cache.list("Node", selector.get("nodeSelector") or {})
        else:
            nodes = self.cache.list("Node", {"cityverse.io/site": site})
        names = sorted(n["metadata"]["name"] for n in nodes if not n.get("spec", {}).get("unschedulable"))
        if not names and site == ops.commission.compiled["bootstrap"]["centralSiteId"]:
            names = ops.template()[0]["node_ids"]
        if not names:
            raise ValueError("No schedulable node for application site " + site)
        return names[0]

    async def remove_application(self, run, row):
        selector = ",".join(k + "=" + v for k, v in labels(run, row["demandId"]).items())
        for kind in ("Service", "Pod"):
            try:
                await self.cache.client.run(
                    "delete",
                    kind,
                    "-l",
                    selector,
                    "--ignore-not-found",
                    "--wait=true",
                    f"--timeout={DELETE_WAIT}s",
                    "--grace-period=0",
                    timeout=DELETE_WAIT + 5,
                    priority=True,
                )
            except KubectlTimeout:
                # The delete is issued before the wait, so a timeout on a busy node may only mean the wait was slow.
                if (await self.cache.client.run("get", kind, "-l", selector, "-o", "name", priority=True)).strip():
                    raise
            except KubectlError as error:
                if "not found" not in str(error).lower():
                    raise
            await self.cache.wait_for(
                lambda c: kind in c.synced and not c.list(kind, labels(run, row["demandId"])), 20
            )
