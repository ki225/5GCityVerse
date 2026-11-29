"""Network API fact capture and explicit-clock response rendering."""
from __future__ import annotations

from typing import Any

def runtime_status(*, observed, runtime_selector, context, namespace, evidence_configured, driver_configured, mutations_enabled, ai, snapshot, state_path, ue_path, now) -> dict[str, Any]:
    if runtime_selector == "kubeadm":
        from backend.onprem.domain.evidence.ue import ran_connected
        ran_ready = ran_connected(observed, now=now)
        ready = observed["status"] in {"established", "stopped"} and ran_ready
        return {"mode": "onprem", "runtimeSelector": "kubeadm", "status": "ready" if ready else "degraded",
                "ai": ai,
                "kubernetes": {"configured": driver_configured,
                               "mutationsEnabled": mutations_enabled,
                               "status": observed["status"], "context": context,
                               "namespace": namespace,
                               "detail": "; ".join(observed["errors"])},
                "free5gc": {"configured": evidence_configured, "status": "verification_unavailable" if not ready and observed["status"] in {"established", "stopped"} else observed["status"],
                            "detail": "; ".join(observed["errors"]) or ("" if ran_ready else "Current NGAP/SCTP peer proof unavailable"),
                            "ranHealth": observed.get('ranHealth')},
                "ue": observed, "persistence": {"type": "sqlite", "path": ue_path}}
    kubernetes = snapshot["runtime"]
    free5gc = snapshot["free5gc"]
    return {
        "mode": "onprem",
        "status": "ready" if kubernetes.get("status") == "ready" and free5gc.get("connected") else "degraded",
        "ai": ai,
        "kubernetes": kubernetes,
        "free5gc": {
            "configured": bool(kubernetes.get("configured")),
            "status": free5gc.get("status"),
            "detail": free5gc.get("error") or kubernetes.get("detail"),
        },
        "persistence": {"type": "json", "path": state_path},
    }


def network_snapshot(status, runtime, *, now_ms, now):
    from backend.onprem.domain.evidence.ue import ran_connected
    ran_ready = ran_connected(status, now=now)
    connected = status["status"] in {"established", "stopped"} and ran_ready
    metrics = {"registeredUeCount": status["registered"], "pduSessionCount": status["pduEstablished"],
               "trafficVerified": status["trafficVerified"], "throughputMbps": None, "latencyMs": None,
               "timestamp": now_ms, "dataSource": "nf-evidence" if status["observedAt"] else "unavailable"}
    slice_values = [{"type": name, **item} for name, item in status["slices"].items()]
    free5gc = {"connected": connected, "status": "verification_unavailable" if not connected and status["status"] in {"established", "stopped"} else status["status"],
               "registeredUes": [row for row in status["perUe"] if row["registered"]],
               "metrics": metrics, "slices": slice_values, "checkedAt": status["observedAt"],
               "source": status["evidenceSources"], "error": "; ".join(status["errors"]) or ("" if ran_ready else "Current NGAP/SCTP peer proof unavailable"),
               "ranHealth": status.get('ranHealth'), "ue": status}
    result = {"runtime": runtime["kubernetes"], "free5gc": free5gc,
              "metrics": metrics, "slices": slice_values}
    return result

from backend.onprem.api.network.daily_observation_projection import public_daily_observation

import asyncio
import os
import time


from backend.onprem.core.time_codec import epoch_millis


class NetworkQueries:
    def __init__(self, controller, state, ai_status, daily_reader):
        self.controller, self.state = controller, state
        self.ai_status, self.daily_reader = ai_status, daily_reader

    def observed_status(self):
        return self.controller.status()

    def runtime_status(self, *, observed=None):
        observed = self.observed_status() if observed is None else observed
        return runtime_status(observed=observed, runtime_selector='kubeadm',
            context=os.environ.get('CITYVERSE_ONPREM_KUBE_CONTEXT'),
            namespace=os.environ.get('CITYVERSE_ONPREM_NAMESPACE', 'free5gc-onprem'),
            evidence_configured=os.environ.get('CITYVERSE_ONPREM_EVIDENCE_MODE') == 'native' or bool(os.environ.get('CITYVERSE_ONPREM_EVIDENCE_URL')),
            driver_configured=self.controller.driver is not None or getattr(getattr(self.controller, 'adapter', None), 'driver', None) is not None,
            mutations_enabled=self.controller.driver is not None, ai=self.ai_status(),
            snapshot=None,
            state_path=str(self.state.path), ue_path=str(self.controller.store.path), now=time.time())

    async def snapshot(self, *, force=False, include_daily=True):
        status = await asyncio.to_thread(self.observed_status)
        result = network_snapshot(status, self.runtime_status(observed=status), now_ms=epoch_millis(), now=time.time())
        if include_daily:
            daily = public_daily_observation(await self.daily_reader(force=force), now=time.time())
            result['free5gc']['dailyNativeObservation'] = daily
            result['dailyNativeObservation'] = daily
        return result
