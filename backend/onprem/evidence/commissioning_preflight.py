"""Trusted startup entry for readonly observations, NOT a commissioning runner.

No HTTP route, CLI request binding/config, policy adapter or capability promotion.
Use the real initialized native controller and existing durable round ledger.
The returned callable runs only read-only AMF/gNB/UPF observations.
"""
from backend.onprem.evidence.commissioning_snapshot import CommissioningSnapshot

def configured_commissioning_preflight(controller,ledger,*,kubectl,kubeconfig):
    snapshot=CommissioningSnapshot(controller,ledger,kubectl=kubectl,kubeconfig=kubeconfig)
    return snapshot.observe
