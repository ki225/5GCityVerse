"""Offline PCF quarantine observer contract and fault injection."""
from copy import deepcopy

import pytest

from backend.onprem.runtime.gen263_read_only import Gen263ReadOnlyObserver
from backend.onprem.runtime.gen263_rollout_port import (
    PCF_POD_UID_ENV, PCF_QUARANTINE_ENV, PCF_RECEIPT_PROBE,
)
from backend.onprem.runtime.ue import EvidenceUnavailable
from backend.onprem.tests.test_gen263_read_only import (
    FakeGnb, FakePolicy, FakeRound, NewPcfTransport, POD_PREFIXES,
    fake_native_pods, timestamp,
)
from backend.onprem.runtime.gen263_read_only import PCF_QUARANTINE_BINARY_DIGEST
from backend.onprem.tests.test_gen263_rollout_port import SA_MOUNT, SA_VOLUME, TOLERATIONS


NOW = 1_800_000_000
IMAGE = "sha256:" + "d" * 64  # Reviewed registry digest is injected, never inferred from local OCI.
DEP = "cityverse-free5gc-pcf-pcf"


class QuarantineTransport(NewPcfTransport):
    def __init__(self, fault=None):
        super().__init__(NOW)
        self.fault = fault
        self.template = {"metadata": {"labels": {"app.kubernetes.io/name": DEP},
            "annotations": {"cityverse.io/gen263-exceptional-rollout": "nonce-1"}},
            "spec": {"containers": [{"name": "pcf", "image": "docker.io/cityverse/pcf@" + IMAGE,
                "env": [PCF_POD_UID_ENV, PCF_QUARANTINE_ENV],
                "readinessProbe": PCF_RECEIPT_PROBE}]}}

    def get(self, *args):
        if args[1] == "node":
            return {"metadata": {"name": "cv5g-cp"}, "status": {"addresses": [
                {"type": "InternalIP", "address": "10.0.0.1"}]}}
        if args[1] == "deployment":
            result = {"metadata": {"name": DEP, "namespace": "free5gc-onprem", "uid": "dep-uid",
                                   "generation": 2},
                "spec": {"strategy": {"type": "Recreate"}, "replicas": 1,
                         "template": deepcopy(self.template)},
                "status": {"observedGeneration": 2, "replicas": 1, "readyReplicas": 1,
                           "updatedReplicas": 1, "availableReplicas": 1}}
            if self.fault == "wrong_template":
                result["spec"]["template"]["spec"]["containers"][0]["readinessProbe"] = {}
            return result
        if args[1] == "replicasets":
            template = deepcopy(self.template)
            template["metadata"]["labels"]["pod-template-hash"] = "hash1"
            return {"items": [{"metadata": {"name": "pcf-rs", "namespace": "free5gc-onprem",
                "uid": "pcf-rs-uid", "ownerReferences": [{"apiVersion": "apps/v1",
                    "kind": "Deployment",
                    "controller": True, "name": DEP, "uid": "dep-uid"}]},
                "spec": {"template": template}}]}
        result = super().get(*args)
        if args[1] == "pods":
            for pod in result["items"]:
                if pod["metadata"]["name"].startswith(POD_PREFIXES["pcf"]):
                    pod["metadata"].update(labels={"app.kubernetes.io/name": DEP,
                        "pod-template-hash": "hash1"},
                        ownerReferences=[{"apiVersion": "apps/v1", "kind": "ReplicaSet", "controller": True,
                                          "name": "pcf-rs", "uid": "pcf-rs-uid"}])
                    pod["spec"] = deepcopy(self.template["spec"])
                    pod["spec"]["containers"][0]["volumeMounts"] = [deepcopy(SA_MOUNT)]
                    pod["spec"]["volumes"] = [deepcopy(SA_VOLUME)]
                    pod["spec"].update(nodeName="cv5g-cp", enableServiceLinks=True,
                        preemptionPolicy="PreemptLowerPriority", priority=0,
                        serviceAccount="default", serviceAccountName="default",
                        tolerations=deepcopy(TOLERATIONS))
                    pod["status"]["hostIP"] = "10.0.0.1"
                    if self.fault == "sidecar":
                        pod["spec"]["containers"].append({"name": "rogue", "image": "rogue"})
                    if self.fault == "extra_volume":
                        pod["spec"]["volumes"].append({"name": "rogue", "emptyDir": {}})
                    if self.fault == "extra_init":
                        pod["spec"]["initContainers"] = [{"name": "rogue", "image": "rogue"}]
                    if self.fault == "unknown_spec":
                        pod["spec"]["unreviewedField"] = True
                    pod["status"]["containerStatuses"][0]["imageID"] = (
                        "docker.io/cityverse/pcf@" + IMAGE)
                    if self.fault == "wrong_image":
                        pod["status"]["containerStatuses"][0]["imageID"] = (
                            "docker.io/other@sha256:" + "a" * 64)
        return result

    def read_pcf_boot_receipt(self, pod):
        raw = super().read_pcf_boot_receipt(pod)
        raw["binarySha256"] = PCF_QUARANTINE_BINARY_DIGEST
        raw["amfStatusSubsCount"] = 0
        return raw

    def read_pcf_current_receipt(self, _pod):
        counters = {"attemptedStores": 0, "deniedStores": 0,
                    "attemptedDeletes": 0, "deniedDeletes": 0}
        names = ("ue", "appSession", "bdtPolicy", "amfStatusSubs")
        raw = {"schemaVersion": "cityverse.pcf-recovery-current/v1",
            "source": "pcf-process-quarantine-current", "podUid": self.new_uid,
            "bootEpoch": "a" * 32, "gateEpoch": "f" * 32,
            "binarySha256": PCF_QUARANTINE_BINARY_DIGEST,
            "observedAt": timestamp(NOW), "quarantineActive": True,
            "inventoryComplete": True, "inventoryScope": "current-pcf-process-four-pools-only",
            "currentZero": True, "pools": dict.fromkeys(names, 0),
            "mutations": {name: deepcopy(counters) for name in names},
            "priorEpochState": "unknown", "externalPolicyState": "unknown",
            "priorEpochExternalNrfState": "unknown",
            "nrfRegistrationState": "disabled-by-quarantine"}
        if self.fault == "wrong_epoch": raw["bootEpoch"] = "b" * 32
        if self.fault == "current_mutation":
            raw["mutations"]["ue"]["attemptedStores"] = 1
        if self.fault == "nrf_registered": raw["nrfRegistrationState"] = "registered"
        if self.fault == "stale_current": raw["observedAt"] = timestamp(NOW - 100)
        return raw


def observe(fault=None, *, reviewed_image=IMAGE):
    observer = Gen263ReadOnlyObserver(cluster_uid="cluster-1",
        transport=QuarantineTransport(fault), gnb_driver=FakeGnb(NOW),
        round_owner=FakeRound(), policy_owner=FakePolicy(),
        pcf_recovery_image_digest=reviewed_image, clock=lambda: NOW)
    expected = {name: pod["metadata"]["uid"] for name, pod in
                zip(POD_PREFIXES, fake_native_pods())}
    return observer.observe(expected_pod_uids=expected, changing="pcf")


def test_quarantine_observer_validates_four_pool_gate_and_unknown_prior_epoch():
    row = observe()["pcf"]
    current = row["currentState"]
    assert current["source"] == "native-pcf-quarantine-current/v1"
    assert all(value == 0 for value in current["pools"].values())
    assert current["nrfRegistrationState"] == "disabled-by-quarantine"
    assert current["priorEpochState"] == current["priorEpochExternalNrfState"] == "unknown"
    assert row["bootAttestation"]["amfStatusSubsCount"] == 0


@pytest.mark.parametrize("fault", ["wrong_image", "wrong_template", "wrong_epoch",
                                   "current_mutation", "nrf_registered", "stale_current",
                                   "sidecar", "extra_volume", "extra_init", "unknown_spec"])
def test_quarantine_observer_fails_closed(fault):
    with pytest.raises(EvidenceUnavailable):
        observe(fault)


def test_quarantine_observer_requires_reviewed_registry_digest():
    with pytest.raises(EvidenceUnavailable):
        observe(reviewed_image="sha256:" + "e" * 64)
