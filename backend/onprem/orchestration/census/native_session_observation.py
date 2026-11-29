"""Read native session observations using the commissioned source identity."""
from __future__ import annotations
import logging


SLICES = ('embb', 'urllc', 'mmtc', 'v2x')
SOURCE = 'amf+smf-pdu+native-ue+free-ran-ue-imsi-sctp+upf-n6/v1'
logger = logging.getLogger("backend.onprem.orchestration.census.collection")

from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
from concurrent.futures import Future, ThreadPoolExecutor, wait
from copy import deepcopy
from backend.onprem.runtime.sources.capture_timing import timing_error_type as _timing_error_type
import json
import time
import uuid
from threading import Event, Lock
from backend.onprem.core.time_codec import timestamp
from backend.onprem.domain.evidence.sessions import probe_inputs


class _NativeSessionObservationMixin:
    def observe(self, generation, *, before_closing=None):
        return self._shared_observation(generation, release_only=False, before_closing=before_closing)

    def _shared_observation(self, generation, *, release_only, before_closing=None):
        """Share only a concurrent identical capture; preserve every source clock."""
        if type(generation) is not int or generation < 0:
            raise EvidenceConflict('No matching durable generation')
        deadline = time.monotonic() + 12
        key = (generation, release_only) if before_closing is None else (generation, release_only, before_closing)
        with self._observation_lock:
            flight = self._observation_flights.get(key)
            leader = flight is None or flight.done()
            if leader:
                flight = Future()
                self._observation_flights[key] = flight
        if not leader:
            _, pending = wait((flight,), timeout=max(0., deadline - time.monotonic()))
            if pending or time.monotonic() >= deadline:
                raise EvidenceUnavailable('Native evidence observation wait exceeded deadline')
            # A caller's cancellation/timeout never cancels another reader.
            return deepcopy(flight.result())
        try:
            result = self._observe(generation, release_only=release_only,
                **({'before_closing':before_closing} if before_closing is not None else {}))
            own_result = deepcopy(result)
            flight.set_result(result)
            return own_result
        except BaseException as error:
            flight.set_exception(error)
            raise
        finally:
            with self._observation_lock:
                if self._observation_flights.get(key) is flight:
                    del self._observation_flights[key]


    def observe_release(self, generation):
        """Native release proof cannot depend on already-disabled UE traffic.

        Keep OAM, kernel residuals and generation/Pod UID fencing unchanged;
        mark traffic unavailable so this snapshot cannot prove establishment.
        """
        return self._shared_observation(generation, release_only=True)


    def _observe(self, generation, *, release_only, before_closing=None):
        current = self.store.current()
        if current is None and generation == 0:
            current = {"generation": 0, "allocation": []}
        if current is None or current["generation"] != generation:
            raise EvidenceConflict("No matching durable generation")
        if not release_only and any('device' in row for row in current['allocation']):
            observer=getattr(self,'device_observer',None)
            if observer is None or not callable(getattr(observer,'observe',None)):
                raise EvidenceIntegrityFault('Native device observer is not commissioned')
            # Before Pods exist the ordinary native inventory authorizes launch;
            # it cannot satisfy the strict v2 readiness verifier. Once every
            # device Pod exists, only the exact native multi-PDU join is accepted.
            from backend.onprem.domain.city.population import shards
            expected={f"cv-ue-g{generation}-{unit.get('podIndex',index)}" for index,unit in enumerate(shards(current['allocation'],self.driver.batch_size))}
            present={p.get('metadata',{}).get('name') for p in self._pod_list(deadline=time.monotonic()+5,managed=True).get('items',[])}
            if expected <= present:
                return observer.observe(generation,**({'before_closing':before_closing} if before_closing is not None else {}))
        if before_closing is not None:
            raise EvidenceUnavailable('Closing native device cohort is unavailable')
        cancel = Event()
        snapshot_started = time.monotonic()
        deadline = snapshot_started + 12
        started = timestamp()
        phase = "native_sources"
        observation_id = uuid.uuid4().hex[:12]
        source_lock = Lock()
        source_timings = {name: {"state": "pending"} for name in (
            "kubernetes_pods", "native_oam", "subscriber_pool",
            "gnb_ngap", "ue_nas", "ue_tun_probes", "generation_uid_recheck",
            *(f"native_upf_{name}" for name in SLICES))}
        if release_only:
            for name in ("subscriber_pool", "gnb_ngap", "ue_nas", "ue_tun_probes"):
                source_timings[name] = {"state": "skipped"}
        failure_type = None

        def timed_source(name, function, *args, **kwargs):
            source_started = time.monotonic()
            with source_lock:
                source_timings[name] = {"state": "running"}
            try:
                value = function(*args, **kwargs)
            except Exception as error:
                with source_lock:
                    source_timings[name] = {"state": "failed",
                        "elapsedMs": round((time.monotonic() - source_started) * 1000),
                        "errorType": _timing_error_type(error)}
                raise
            with source_lock:
                source_timings[name] = {"state": "complete",
                    "elapsedMs": round((time.monotonic() - source_started) * 1000)}
            return value

        try:
            with ThreadPoolExecutor(max_workers=8) as executor:
                native_future = executor.submit(timed_source, "native_oam", self.native.collect,
                                                cancel=cancel, deadline=deadline)
                subscriber_future = None if release_only else executor.submit(
                    timed_source, "subscriber_pool", self.subscribers.collect)
                upf_futures = {name: executor.submit(timed_source, f"native_upf_{name}", self._upf, name)
                               for name in self.upf_urls}
                pod_future = executor.submit(timed_source, "kubernetes_pods", self._pod_list,
                                             deadline=deadline)
                phase = "kubernetes_pods"
                pods = pod_future.result()["items"]
                phase = "native_oam"
                native = native_future.result()
                phase = "subscriber_pool"
                subscribers = subscriber_future.result() if subscriber_future else {}
                phase = 'pod_ownership'
                owned, rows, batches = probe_inputs(current, pods, native, release_only=release_only,
                                                   endpoints=self.endpoints)
                pod_by_name = {pod['metadata']['name']: pod for pod in owned.values()}
                # Probe inputs depend on Pod ownership and SMF, not UPF dumps.
                # Start these independent reads on the same capture deadline;
                # publish only after their complete cross-source join below.
                gnb_future = None if release_only else executor.submit(
                    timed_source, 'gnb_ngap', self._gnb, pods)
                nas_future = None if release_only else executor.submit(
                    timed_source, 'ue_nas', self._nas_states, list(pod_by_name.values()), generation, cancel, deadline)
                probe_future = None if release_only else executor.submit(
                    timed_source, 'ue_tun_probes', self.prober.probe_many,
                    [(pod_by_name[name], group) for name, group in batches.items()], cancel=cancel, deadline=deadline)
                dumps = {}
                try:
                    for name, future in upf_futures.items():
                        phase = f"native_upf_{name}"
                        dumps[name] = future.result()
                    phase = 'ue_tun_probes'
                    probed = probe_future.result() if probe_future else []
                    nas_states = nas_future.result() if nas_future else {}
                    phase = 'gnb_ngap'
                    gnb = gnb_future.result() if gnb_future else {}
                except Exception:
                    cancel.set()
                    raise
            if time.monotonic() >= deadline:
                raise EvidenceUnavailable("Native source snapshot exceeded freshness deadline")
            phase = "source_join"
            # _probe_inputs already rejects duplicate native SUPIs. Its rows
            # also include owned UEs not yet present in OAM; those must remain
            # observable as pending rather than invalidate the entire snapshot.
            sessions = {}
            residual = []
            for name, dump in dumps.items():
                for session in dump["sessions"]:
                    ip = session["ip"]
                    if ip in sessions or session.get("upf") != name:
                        raise EvidenceIntegrityFault("Duplicate or incorrectly attributed UPF PDU IP")
                    sessions[ip] = session
                residual.extend(dump["residuals"])
            matched_ips = set()
            for supi in set(rows) | set(owned):
                row = rows.setdefault(supi, {"supi": supi})
                pod = owned.get(supi)
                row["generation"] = int(pod["metadata"]["labels"]["cityverse.io/generation"]) if pod else -1
                smf = row.get("smf", {})
                upf = sessions.get(smf.get("ip"))
                if upf and smf.get("sessionId"):
                    matched_ips.add(smf["ip"])
                    row["upf"] = {**upf, "sessionId": smf["sessionId"]}
                    smf["upf"] = upf["upf"]
            if not release_only and generation == 0 and not all(item.get("ngapAssociated") is True for item in gnb.values()):
                raise EvidenceUnavailable("Native bootstrap awaits all four gNB NGAP associations")
            for probe in probed:
                rows[probe["supi"]].update(probe)
            for supi, state in nas_states.items():
                rows[supi]['nas'] = state
                rows[supi]['ownedPodUid'] = owned[supi]['metadata']['uid']
            # Preserve every unresolved kernel context even without a SUPI;
            # verifier treats these as residual runtime identities, blocking zero.
            for index, state in enumerate([*residual, *(value for ip, value in sessions.items() if ip not in matched_ips)]):
                key = f"residual-upf-{index}"
                rows[key] = {"supi": key, "generation": -1, "upf": state}
            latest = self.store.current()
            phase = "generation_uid_recheck"
            current_pods = timed_source("generation_uid_recheck", self._pod_list,
                                        deadline=deadline, managed=True)["items"]
            current_uids = {pod["metadata"]["name"]: pod["metadata"]["uid"] for pod in current_pods}
            original_uids = {pod["metadata"]["name"]: pod["metadata"]["uid"] for pod in pods if pod.get("metadata", {}).get("labels", {}).get("cityverse.io/managed-by") == "onprem-ue-controller"}
            latest_generation = latest["generation"] if latest else 0
            if latest_generation != generation or current_uids != original_uids:
                cancel.set()
                raise EvidenceUnavailable("Generation or Pod UID changed during observation")
            if time.monotonic() >= deadline:
                raise EvidenceUnavailable("Native evidence snapshot exceeded freshness deadline")
            sources = dict(native["sources"])
            ue_observed = (min(row["ue"]["observedAt"] for row in probed) if probed else timestamp())
            ue_source = ('kubernetes-uid:free-ran-ue-tun' if getattr(self.driver, 'backend', None) == 'free-ran-ue'
                         else 'kubernetes-uid:ueransim-nr-cli')
            sources.update({"upf": {"available": True, "source": "gtp5g-netlink:commissioned-upfs", "epoch": json.dumps({name: dump["epoch"] for name, dump in dumps.items()}, sort_keys=True), "observedAt": min(dump["observedAt"] for dump in dumps.values())},
                            "ue": {"available": True, "source": ue_source, "observedAt": ue_observed},
                            "traffic": {"available": not release_only, "source": "not-collected:release-only" if release_only else "ue-tun:icmp-request-reply", "observedAt": ue_observed}})
            sources['upf']['inventories']={name:{'epoch':dump['epoch'],'sessionCount':len(dump['sessions']),
                'residualCount':len(dump['residuals']),'observedAt':dump['observedAt']} for name,dump in dumps.items()}
            return {"schemaVersion": "cityverse.evidence/v1", "generation": generation, "observedAt": timestamp(),
                    "captureDurationMs": round((time.monotonic() - snapshot_started) * 1000),
                    "sources": sources, "ues": list(rows.values()), "gnb": gnb, "subscriberPool": subscribers}
        except Exception as exc:
            cancel.set()
            failure_type = _timing_error_type(exc)
            # Only a fixed phase and exception class cross the API boundary;
            # raw database/HTTP errors can contain credentials or private URLs.
            if isinstance(exc, (EvidenceConflict, EvidenceIntegrityFault)):
                raise
            raise EvidenceUnavailable(f"Native evidence unavailable: phase={phase}; errorType={type(exc).__name__}") from None
        finally:
            try:
                finished = time.monotonic()
                elapsed_ms = round((finished - snapshot_started) * 1000)
                if failure_type is not None or elapsed_ms >= 500:
                    with source_lock:
                        sources = {name: dict(value) for name, value in source_timings.items()}
                    row = {"wallTimeUnixMs": round(time.time() * 1000),
                           "observationId": observation_id, "phase": phase,
                           "outcome": "failed" if failure_type is not None else "complete",
                           "elapsedMs": elapsed_ms,
                           "deadlineRemainingMs": round((deadline - finished) * 1000),
                           "sourceMs": sources,
                           "errorType": failure_type}
                    logger.warning("native_observation_timing %s", json.dumps(row, sort_keys=True))
            except Exception:
                pass  # Diagnostic logging must never alter native evidence semantics.
