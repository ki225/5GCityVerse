"""Registry of the pre-declared UPF slots: deploy, drain and recovery after a restart.

A slot is a UPF the city compiler declared (compiled city.upfSlots) but did not render: its ConfigMap and Deployment
live as templates in the ConfigMap cityverse-upf-slots. Deploying a slot creates those objects, registers the UPF with
the SMF (upf-control), waits for the PFCP association and only then lets the SMF select it; draining reverses it.

State transitions (every one is covered by tests/test_upf_slot_registry.py):

  absent    --deploy-->                      deploying
  deploying --Pod ready, register, PFCP-->   registered
  registered --selection(accepting)-->       accepting
  deploying/registered --failure, rollback ok--> absent
  deploying/registered --failure, rollback failed--> cleanup
  accepting --drain: selection(false)-->     draining
  draining  --sessions moved, objects gone--> removing --> absent
  draining  --sessions remain-->             draining (partial; a later drain continues)
  removing  --unregister fails-->            draining (the SMF still knows the UPF)
  removing  --unregister done, delete fails--> cleanup
  cleanup   --retry_cleanup / deploy / recover: unregister if registered, delete objects--> absent (else stays cleanup)
  deploying/removing/cleanup found at start-up --recover--> cleanup attempt (never revived as accepting)
  absent/accepting/draining/registered at start-up --recover--> re-registered | adopted | unregistered | absent

deploying and removing are never resting states: they exist only while the slot lock is held, and a failure or a restart
moves them to absent or cleanup, which the next round (retry_cleanup) or deploy retries. The state, the SMF version
last seen, the owner and the last error are kept in <state dir>/upf-slots.json (written atomically). The SMF is the
authority for what is registered: after a restart of either side recover() compares kube, the SMF and the file.
"""
import asyncio
import json
import logging
import os
import time
from pathlib import Path

from backend.onprem.core import agent_gateway
from backend.onprem.runtime.resources.kube_cache import KubectlError
from backend.onprem.runtime.resources.upf_control import SmfConflict, SmfUpfClient
from backend.onprem.runtime.ue.gnb_deployment import ready as pod_ready

LOG = logging.getLogger(__name__)

TEMPLATES = "cityverse-upf-slots"
STATES = ("absent", "deploying", "registered", "accepting", "draining", "removing", "cleanup")
DEPLOYED = ("registered", "accepting", "draining")  # a UPF Pod exists and the SMF knows it
READY_TIMEOUT = 120
PFCP_TIMEOUT = 60
POLL_SECONDS = 1.0
DRAIN_POLL_SECONDS = 45  # only the default; the action passes the budget it has left
SYNC_TIMEOUT = 30


class UpfSlotRejected(ValueError):
    """A precondition failed before anything was written."""


def cpu_millicores(value):
    text = str(value or "0")
    return int(float(text[:-1])) if text.endswith("m") else int(float(text) * 1000)


def slot_requests_millicores(slot):
    return cpu_millicores(((slot.get("resources") or {}).get("requests") or {}).get("cpu"))


def slot_definitions(compiled):
    return list(((compiled or {}).get("city") or {}).get("upfSlots") or [])


def registry_for(context):
    """The registry of this context, created on first use; None when the city declares no UPF slots."""
    existing = getattr(context, "upf_slots", None)
    if isinstance(existing, UpfSlots):
        return existing
    try:
        commission = context.bootstrap_commission
        if not slot_definitions(commission.compiled) or context.kube_cache is None:
            return None
        registry = UpfSlots(context)
    except Exception:
        return None
    try:
        context.upf_slots = registry
    except AttributeError:
        pass
    return registry


def recovery_incomplete(done):
    """True when a recover() result still needs another attempt: a slot ended in error or was skipped."""
    return any(action in ("error", "skipped") for action in (done or {}).values())


def _step(slot, phase, started, result):
    LOG.info("scenario_upf_slot slot=%s phase=%s seconds=%.2f result=%s", slot, phase, time.monotonic() - started, result)


class UpfSlots:
    def __init__(self, context, *, client=None, state_file=None, owner=None, ready_timeout=READY_TIMEOUT,
                 pfcp_timeout=PFCP_TIMEOUT, poll=POLL_SECONDS, clock=time.time, sync_timeout=SYNC_TIMEOUT):
        self.context = context
        self._client = client
        self._state_file = Path(state_file) if state_file else None
        self._owner = owner
        self.ready_timeout, self.pfcp_timeout, self.poll, self.clock = ready_timeout, pfcp_timeout, poll, clock
        self.sync_timeout = sync_timeout
        self.capable = False
        self.targets = set()  # slot ids the backend may name as an SMF session target
        self._state = None

    # definitions and persisted state ---------------------------------------------------------------------------
    @property
    def slots(self):
        return slot_definitions(self.context.bootstrap_commission.compiled)

    def slot(self, slot_id):
        found = next((s for s in self.slots if s["id"] == slot_id), None)
        if found is None:
            raise UpfSlotRejected(f"Unknown UPF slot {slot_id}")
        return found

    @property
    def state_file(self):
        if self._state_file is None:
            journals = Path(self.context.settings.round_state_file).parent
            home = next((d for d in (journals.parent, journals) if (d / "ownership.json").is_file()), journals)
            self._state_file = home / "upf-slots.json"
        return self._state_file

    @property
    def owner(self):
        if self._owner is None:
            owner = None
            try:
                owner = json.loads((self.state_file.parent / "ownership.json").read_text(encoding="utf-8")).get("id")
            except (OSError, ValueError, AttributeError):
                pass
            self._owner = str(owner or getattr(self.context.bootstrap_commission, "namespace", "cityverse"))
        return self._owner

    def _load(self):
        if self._state is None:
            try:
                saved = json.loads(self.state_file.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                saved = {}
            self._state = {s["id"]: dict(saved.get(s["id"]) or {}) for s in self.slots}
            for row in self._state.values():
                row.setdefault("state", "absent")
        return self._state

    def row(self, slot_id):
        return self._load().setdefault(slot_id, dict(state="absent"))

    def _save(self):
        path = self.state_file
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(path.name + ".tmp")
        temporary.write_text(json.dumps(self._load(), sort_keys=True, indent=2), encoding="utf-8")
        os.replace(temporary, path)

    def _set(self, slot_id, state, **fields):
        row = self.row(slot_id)
        before = dict(row)
        row.update(state=state, since=self.clock(), **fields)
        try:
            self._save()
        except OSError:
            row.clear()
            row.update(before)  # a state that was not written is not entered
            raise

    def deployed_ids(self):
        return [s["id"] for s in self.slots if self.row(s["id"])["state"] in DEPLOYED]

    def view(self):
        """{slotId: dict} for decisions and tools: the declaration plus the current state."""
        result = {}
        for slot in self.slots:
            row = self.row(slot["id"])
            result[slot["id"]] = dict(
                id=slot["id"], site=slot["site"], tier=slot.get("tier"), state=row["state"],
                deployed=row["state"] in DEPLOYED, accepting=row["state"] == "accepting",
                requestsCpuMillicores=slot_requests_millicores(slot), smfVersion=row.get("smfVersion"),
                owner=row.get("owner"), since=row.get("since"), lastError=row.get("lastError"))
        return result

    def smf_targets(self, base):
        """The SMF session targets of the scenario configuration plus the slots that may hold sessions."""
        targets = dict(base)
        for slot_id in self.targets:
            targets.setdefault(slot_id, {})
        return targets

    # SMF -------------------------------------------------------------------------------------------------------
    def smf(self):
        if self._client is None:
            sessions = self.context.city_observation_configuration.scenario_resources()["sessions"]
            self._client = SmfUpfClient(sessions["smfOrigin"], timeout=sessions.get("requestTimeoutSeconds", 5))
        return self._client

    @agent_gateway.managed("read", "smf.upf_capability")
    async def refresh_capability(self):
        try:
            self.capable = (await asyncio.to_thread(self.smf().capabilities)).get("register") is True
        except Exception as error:
            agent_gateway.current().settle("failed", type(error).__name__)
            LOG.info("scenario_upf_slot capability_unavailable %s", str(error)[:200])
            self.capable = False
        return self.capable

    async def _read(self, slot_id):
        return await asyncio.to_thread(self.smf().read, slot_id)

    async def require_ready(self, slot_id):
        """UpfSlotRejected unless the SMF, asked now, has the UPF associated and accepting: the saved state does not notice a
        UPF or SMF that restarted since. An SMF that does not answer is not ready either."""
        try:
            state = await self._read(slot_id)
        except Exception as error:
            raise UpfSlotRejected(f"UPF {slot_id} readiness is unknown: {type(error).__name__}") from None
        missing = [k for k in ("registered", "pfcp_associated", "accepting") if state.get(k) is not True]
        if missing:
            raise UpfSlotRejected(f"UPF {slot_id} is not ready for sessions: not {', '.join(missing)}")

    async def _write(self, name, slot_id, operation, *, check_owners=None, **extra):
        """One compare-and-swap write. The version comes from a read just before; a 409 gives no reason, so it is
        re-read once and tried again before it is reported."""
        for attempt in (0, 1):
            current = await self._read(slot_id)
            if name == "unregister":
                if current.get("registered") is not True:
                    return None  # not (or no longer) registered: already clear
                # The SMF accepts the removal only with the operation of its last write.
                operation = current.get("operation_id") or operation
            expected = current.get("version") or "absent"
            call = getattr(self.smf(), name)
            if check_owners:
                await check_owners(current)
            agent_gateway.begin_write()
            try:
                result = await asyncio.to_thread(lambda: call(slot_id, **extra, owner=self.owner, operation=operation,
                                                              expected=expected))
            except SmfConflict:
                if attempt:
                    raise
                continue
            row = self.row(slot_id)
            version = (result or {}).get("version") or current.get("version")
            if version is not None:
                row["smfVersion"] = version
                try:
                    self._save()
                except OSError:
                    LOG.warning("scenario_upf_slot slot=%s phase=save result=failed", slot_id)
            return result
        raise AssertionError("unreachable")

    async def _wait_pfcp(self, slot_id):
        deadline = time.monotonic() + self.pfcp_timeout
        while True:
            state = await self._read(slot_id)
            if state.get("pfcp_associated") is True:
                return state
            if time.monotonic() >= deadline:
                raise TimeoutError(f"{slot_id}: no PFCP association after {self.pfcp_timeout:g}s")
            await asyncio.sleep(self.poll)

    # kube ------------------------------------------------------------------------------------------------------
    async def _template(self, slot_id):
        cache = self.context.kube_cache
        config = cache.get("ConfigMap", TEMPLATES)
        if config is None:
            try:
                config = json.loads(await cache.client.run("get", "configmap", TEMPLATES, "-o", "json"))
            except KubectlError:
                config = None
        raw = ((config or {}).get("data") or {}).get(slot_id + ".json")
        if not raw:
            raise UpfSlotRejected(f"No object template for {slot_id} in ConfigMap/{TEMPLATES}")
        document = json.loads(raw)
        return document["configMap"], document["deployment"]

    async def _create(self, doc):
        client = self.context.kube_cache.client
        kind, name = doc["kind"], doc["metadata"]["name"]
        try:
            await client.run("create", "-f", "-", document=doc)
        except KubectlError as error:
            if "AlreadyExists" not in str(error):
                raise
            obj = json.loads(await client.run("get", kind, name, "-o", "json"))
            same = (obj.get("data") == doc.get("data") if kind == "ConfigMap"
                    else obj["spec"]["selector"] == doc["spec"]["selector"])
            if not same:
                raise RuntimeError(f"{kind}/{name} has a conflicting configuration") from None

    async def _delete(self, docs):
        client = self.context.kube_cache.client
        for doc in docs:
            await client.run("delete", doc["kind"].lower(), doc["metadata"]["name"], "--ignore-not-found", "--wait=false")

    def _serving_pod(self, cache, deployment, slot_id):
        found = cache.get("Deployment", deployment) or {}
        status = found.get("status") or {}
        generation = (found.get("metadata") or {}).get("generation")
        if not status.get("readyReplicas") or (generation is not None and status.get("observedGeneration") != generation):
            return None
        return next((p for p in cache.list("Pod", {"app.kubernetes.io/name": slot_id}) if pod_ready(p)), None)

    def _lock(self, slot_id):
        return self.context.resource_locks.hold("upf-slot:" + slot_id, timeout=None)

    # deploy ----------------------------------------------------------------------------------------------------
    async def deploy(self, slot_id, operation):
        slot = self.slot(slot_id)
        async with self._lock(slot_id):
            if self.row(slot_id)["state"] == "cleanup":
                agent_gateway.begin_write()
                await self._cleanup(slot_id, operation)
            if self.row(slot_id)["state"] != "absent":
                raise UpfSlotRejected(f"UPF slot {slot_id} is {self.row(slot_id)['state']}, not absent")
            if not await self.refresh_capability():
                raise UpfSlotRejected("The SMF does not allow registering a UPF")
            config_map, deployment = await self._template(slot_id)
            docs = [config_map, deployment]
            steps, created, registered, selected = {}, [], False, False
            cache = self.context.kube_cache
            agent_gateway.begin_write()
            self._set(slot_id, "deploying", owner=self.owner, operation=operation, lastError=None)
            began = time.monotonic()

            def done(phase, started, result="ok"):
                steps[phase] = round(time.monotonic() - started, 3)
                _step(slot_id, phase, started, result)

            try:
                started = time.monotonic()
                for doc in docs:
                    created.append(doc)  # a create that timed out may still have gone through: it is rolled back too
                    await self._create(doc)
                done("create", started)
                started = time.monotonic()
                try:
                    pod = await cache.wait_for(lambda c: self._serving_pod(c, deployment["metadata"]["name"], slot_id),
                                               self.ready_timeout)
                except (TimeoutError, asyncio.TimeoutError):
                    raise TimeoutError(f"{slot_id}: Pod not Ready after {self.ready_timeout:g}s") from None
                done("pod-ready", started)
                started = time.monotonic()
                registered = True  # the SMF may apply a register whose answer is lost: the rollback always unregisters
                await self._write("register", slot_id, operation)
                self._set(slot_id, "registered", smfVersion=self.row(slot_id).get("smfVersion"))
                done("register", started)
                started = time.monotonic()
                await self._wait_pfcp(slot_id)
                done("pfcp-associated", started)
                started = time.monotonic()
                self.targets.add(slot_id)  # every PDU names its target once more than one UPF exists: before selection
                selected = True
                await self._write("selection", slot_id, operation, accepting=True)
                final = await self._read(slot_id)
                if final.get("accepting") is not True:
                    raise RuntimeError(f"{slot_id}: the SMF does not report the UPF as accepting")
                done("selection", started)
            except BaseException as error:
                failure = str(error)[:300] or type(error).__name__
                await asyncio.shield(self._rollback(slot_id, operation, created, registered, selected, failure))
                raise
            self._set(slot_id, "accepting", smfVersion=final.get("version") or self.row(slot_id).get("smfVersion"),
                      lastError=None)
            return dict(slotId=slot_id, site=slot["site"], tier=slot.get("tier"), state="accepting",
                        podUid=pod["metadata"]["uid"], podName=pod["metadata"]["name"], smfVersion=final.get("version"),
                        steps=steps, seconds=round(time.monotonic() - began, 3), pfcpAssociatedSeconds=steps["pfcp-associated"])

    async def _rollback(self, slot_id, operation, docs, registered, selected, failure):
        errors = []
        self.targets.discard(slot_id)
        if selected:
            try:
                await self._write("selection", slot_id, operation, accepting=False)
            except Exception as error:
                errors.append(f"selection: {error}")
        if registered:
            try:
                await self._write("unregister", slot_id, operation)
            except Exception as error:
                errors.append(f"unregister: {error}")
        if docs:
            try:
                await self._delete(reversed(docs))
            except Exception as error:
                errors.append(f"delete: {error}")
        message = failure + ("; rollback: " + "; ".join(errors) if errors else "")
        # Nothing is left behind unless a rollback step itself failed; then the slot is in cleanup, which is retried.
        self._set_quietly(slot_id, "absent" if not errors else "cleanup", lastError=message[:600])
        LOG.warning("scenario_upf_slot slot=%s phase=rollback result=%s", slot_id, message[:300])

    def _set_quietly(self, slot_id, state, **fields):
        try:
            self._set(slot_id, state, **fields)
        except OSError:
            self.row(slot_id).update(state=state, **fields)  # in memory at least; the file follows with the next write

    # cleanup ---------------------------------------------------------------------------------------------------
    async def retry_cleanup(self):
        """Retry the cleanup of every slot left in cleanup (called once per decision round). Never raises."""
        done = {}
        for slot in self.slots:
            slot_id = slot["id"]
            if self.row(slot_id)["state"] != "cleanup":
                continue
            async with self._lock(slot_id):
                if self.row(slot_id)["state"] == "cleanup":
                    try:
                        with agent_gateway.call("action", "upf_slot.cleanup") as gate:
                            done[slot_id] = await self._cleanup(slot_id, "cleanup-" + str(int(self.clock())))
                            if done[slot_id] != "absent":
                                gate.settle("failed", "cleanup_incomplete")
                    except Exception as error:
                        done[slot_id] = "error"
                        LOG.warning("scenario_upf_slot slot=%s phase=cleanup result=error %s", slot_id, str(error)[:300])
        return done

    async def _cleanup(self, slot_id, operation):
        """Close, unregister and remove whatever of the slot is left; absent when all of it is gone, else cleanup."""
        errors = []
        self.targets.discard(slot_id)
        try:
            state = await self._read(slot_id)
            if state.get("registered") is True:
                if state.get("accepting") is True:
                    await self._write("selection", slot_id, operation, accepting=False)
                await self._write("unregister", slot_id, operation)
        except Exception as error:
            errors.append(f"smf: {str(error) or type(error).__name__}")
        try:
            try:
                docs = list(reversed(await self._template(slot_id)))
            except Exception:
                docs = [dict(kind="Deployment", metadata=dict(name=slot_id)),
                        dict(kind="ConfigMap", metadata=dict(name=slot_id + "-config"))]
            await self._delete(docs)
        except Exception as error:
            errors.append(f"delete: {str(error) or type(error).__name__}")
        if errors:
            self._set_quietly(slot_id, "cleanup", lastError="; ".join(errors)[:600])
            _step(slot_id, "cleanup", time.monotonic(), "failed")
            return "cleanup"
        self._set_quietly(slot_id, "absent", smfVersion=None, lastError=None)
        _step(slot_id, "cleanup", time.monotonic(), "ok")
        return "absent"

    @agent_gateway.managed("read", "smf.slot_census")
    async def census(self):
        """{slotId: [session dicts as the SMF lists them] | None (unreadable)} of the deployed slots."""
        async def sessions(slot_id):
            try:
                return list((await self._read(slot_id)).get("sessions") or [])
            except Exception as error:
                agent_gateway.current().settle("failed", type(error).__name__)
                return None
        slots = self.deployed_ids()
        return dict(zip(slots, await asyncio.gather(*map(sessions, slots))))

    # drain -----------------------------------------------------------------------------------------------------
    async def drain(self, slot_id, operation, *, sessions, move, release=None, budget=DRAIN_POLL_SECONDS, check_owners=None):
        """Stop new sessions, move the ones on the slot away (await sessions() -> demand ids on it, await move(demandId)
        steers one to the default UPF), wait for the SMF to report none left, then unregister and remove the objects. A slot that
        cannot be emptied stays draining; the result then has drainComplete=False."""
        self.slot(slot_id)
        async with self._lock(slot_id):
            state = self.row(slot_id)["state"]
            if state not in ("accepting", "draining", "registered"):
                raise UpfSlotRejected(f"UPF slot {slot_id} is {state}, nothing to drain")
            steps, began = {}, time.monotonic()
            started = time.monotonic()
            await self._write("selection", slot_id, operation, accepting=False, check_owners=check_owners)
            self._set(slot_id, "draining", operation=operation, lastError=None)
            steps["selection-closed"] = round(time.monotonic() - started, 3)
            moves, failed = [], []
            for demand_id in list(await sessions()):
                started = time.monotonic()
                try:
                    await move(demand_id)
                    moves.append(dict(demandId=demand_id, ok=True, seconds=round(time.monotonic() - started, 3)))
                except Exception as error:
                    failed.append(demand_id)
                    moves.append(dict(demandId=demand_id, ok=False, error=(str(error) or type(error).__name__)[:200]))
                _step(slot_id, "drain-move " + demand_id, started, "ok" if demand_id not in failed else "failed")
            if release is not None:
                # Sessions the SMF still lists on the slot that no demand of the round accounts for (they outlive a
                # scenario): release(listed sessions) frees each one and answers one outcome dict per UE or session.
                leftovers = list((await self._read(slot_id)).get("sessions") or [])
                if leftovers:
                    for outcome in await release(leftovers):
                        moves.append(outcome)
                        if not outcome.get("ok"):
                            failed.append(outcome.get("supi") or outcome.get("ueId"))
            started = time.monotonic()
            deadline = started + (0 if failed else budget)
            while True:
                state = await self._read(slot_id)
                remaining = len(state.get("active_session_keys") or ()) + len(state.get("inflight_session_keys") or ())
                left = list(await sessions())
                if (not remaining and not left) or time.monotonic() >= deadline:
                    break
                await asyncio.sleep(self.poll)
            steps["sessions-cleared"] = round(time.monotonic() - started, 3)
            if remaining or left:
                self._set(slot_id, "draining", lastError=f"{remaining} sessions remain after drain")
                _step(slot_id, "drain", began, f"partial remaining={remaining}")
                return dict(slotId=slot_id, state="draining", drainComplete=False, remainingSessions=max(remaining, len(left)),
                            remainingDemands=left, moves=moves, steps=steps, seconds=round(time.monotonic() - began, 3))
            started = time.monotonic()
            config_map, deployment = await self._template(slot_id)
            self._set(slot_id, "removing")
            try:
                await self._write("unregister", slot_id, operation)
            except BaseException as error:
                self._set_quietly(slot_id, "draining", lastError=("unregister: " + (str(error) or type(error).__name__))[:600])
                raise
            try:
                await self._delete([deployment, config_map])
            except BaseException as error:
                # The SMF no longer knows the UPF: only the objects are left, which cleanup retries.
                self._set_quietly(slot_id, "cleanup", lastError=("delete: " + (str(error) or type(error).__name__))[:600])
                raise
            self.targets.discard(slot_id)
            self._set(slot_id, "absent", smfVersion=None, lastError=None)
            steps["removed"] = round(time.monotonic() - started, 3)
            _step(slot_id, "drain", began, "complete")
            return dict(slotId=slot_id, state="absent", drainComplete=True, remainingSessions=0, remainingDemands=[],
                        moves=moves, steps=steps, seconds=round(time.monotonic() - began, 3))

    # recovery ---------------------------------------------------------------------------------------------------
    async def recover(self):
        """Reconcile every slot with kube and the SMF after a restart of the backend (or of the SMF, which forgets
        its registrations). Never raises; {slotId: action} says what was done."""
        done = {}
        if not self.slots:
            return done
        await self.refresh_capability()
        cache = self.context.kube_cache
        try:
            # An unsynchronised cache has no Deployments yet: a healthy slot would look gone. Without that fact nothing
            # destructive is done.
            await cache.wait_for(lambda c: "Deployment" in c.synced, self.sync_timeout)
        except (TimeoutError, asyncio.TimeoutError):
            LOG.warning("scenario_upf_slot phase=recover result=skipped reason=kube cache not synced after %ss", self.sync_timeout)
            return {slot["id"]: "skipped" for slot in self.slots}
        for slot in self.slots:
            slot_id = slot["id"]
            async with self._lock(slot_id):
                try:
                    done[slot_id] = await self._recover_one(slot_id, cache)
                except Exception as error:
                    done[slot_id] = "error"
                    self.row(slot_id)["lastError"] = (str(error) or type(error).__name__)[:600]
                    try:
                        self._save()
                    except OSError:
                        pass
                    LOG.warning("scenario_upf_slot slot=%s phase=recover result=error %s", slot_id, str(error)[:300])
        return done

    async def _recover_one(self, slot_id, cache):
        previous = self.row(slot_id)["state"]
        operation = "recover-" + str(int(self.clock()))
        if previous in ("deploying", "removing", "cleanup"):
            return await self._cleanup(slot_id, operation)  # an interrupted deploy or removal is finished, never revived
        present = cache.get("Deployment", slot_id) is not None
        smf = await self._read(slot_id)
        known = smf.get("registered") is True
        if present and not known:
            await self._write("register", slot_id, operation)
            await self._wait_pfcp(slot_id)
            self.targets.add(slot_id)
            if previous == "draining":
                await self._write("selection", slot_id, operation, accepting=False)
                self._set(slot_id, "draining", lastError=None)
            else:
                await self._write("selection", slot_id, operation, accepting=True)
                self._set(slot_id, "accepting", lastError=None)
            return "re-registered"
        if present:
            self.targets.add(slot_id)
            if smf.get("accepting") is True:
                self._set(slot_id, "accepting", smfVersion=smf.get("version"), lastError=None)
            elif previous == "draining":
                self._set(slot_id, "draining", smfVersion=smf.get("version"), lastError=None)
            elif smf.get("pfcp_associated") is True:
                await self._write("selection", slot_id, operation, accepting=True)
                self._set(slot_id, "accepting", lastError=None)
            else:
                self._set(slot_id, "registered", smfVersion=smf.get("version"), lastError=None)
            return "adopted"
        if known:
            if smf.get("accepting") is True:
                await self._write("selection", slot_id, operation, accepting=False)
            await self._write("unregister", slot_id, operation)
            self._set(slot_id, "absent", smfVersion=None, lastError=None)
            return "unregistered"
        self.targets.discard(slot_id)
        if previous != "absent" or self.row(slot_id).get("lastError"):
            self._set(slot_id, "absent", smfVersion=None, lastError=None)
        return "absent"
