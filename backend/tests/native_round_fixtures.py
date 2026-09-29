"""N6 Pod fixtures from the production renderer, with observed Pod fields added."""
from copy import deepcopy
import importlib.util
from pathlib import Path


def rendered_n6_pods():
    path = Path(__file__).parents[2] / "infrastructure/onprem-kubeadm/runtime.py"
    spec = importlib.util.spec_from_file_location("native_renderer_fixture", path)
    renderer = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(renderer)
    pods = []
    for name, _, _ in renderer.SLICES:
        deployment = renderer.deployment("n6-" + name, "upf", renderer.LOCK["images"]["probe"],
                                         ["/bin/sh", "-ec", "exec sleep infinity"], {})
        renderer.add_n6_traffic_worker(deployment)
        pod = deepcopy(deployment["spec"]["template"])
        pod["metadata"].update(name="n6-" + name + "-replica", uid="uid-n6-" + name,
                               namespace="free5gc-onprem")
        pod["status"] = {"phase": "Running"}
        pods.append(pod)
    return pods
