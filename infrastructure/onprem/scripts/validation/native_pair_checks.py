"""Offline CLI checks, called only with bytes from a completely verified OCI."""
import copy
from dataclasses import asdict
import json
import subprocess

import yaml
from oci_artifact import require
from native_artifact_profiles import REGISTRATION, NSSAI_AUTHORIZATION


def check_pair_cli(executable, work, gnb_configuration, source, registration_profile):
    if registration_profile is not None:
        from backend.onprem.domain.evidence.registration import RegistrationOnlyProfile
        if type(registration_profile) is dict:
            registration_profile = RegistrationOnlyProfile.from_document(registration_profile)
        require(type(registration_profile) is RegistrationOnlyProfile,
                "exact validated native registration profile required")
    def run(arguments):
        return subprocess.run([str(executable), *arguments], cwd=work, capture_output=True,
                              text=True, timeout=15, env={"PATH": "/usr/bin:/bin", "LANG": "C"})
    path = work / "gnb.json"
    for mutation in ({"pduCompletionTimeoutMilliseconds": 0}, {"pduLifecycleMode": "unknown"}):
        invalid = copy.deepcopy(gnb_configuration)
        invalid["gnb"].update(mutation)
        path.write_text(json.dumps(invalid), encoding="utf-8")
        require(run(["gnb", "--validate-config", "--config", str(path)]).returncode != 0,
                "verified pair binary accepts invalid deferred configuration")
    # Build-only sample credentials remain local and are never used on a network.
    # Zero-population verification is capability evidence, not UE registration.
    ue = yaml.safe_load((source / "config/ue.yaml").read_text())
    services = ([asdict(s) for s in registration_profile.authorizations[0][1]] if registration_profile else
                [{"dnn": "artifact-probe", "sst": 1, "sd": "000001"}])
    ue["ue"]["authorizedServices"] = services
    budgets = (dict(registrationMilliseconds=registration_profile.registration_timeout_ms,
                    controlMilliseconds=registration_profile.control_timeout_ms,
                    stopMilliseconds=registration_profile.stop_timeout_ms) if registration_profile else
               {"registrationMilliseconds": 1000, "controlMilliseconds": 2000, "stopMilliseconds": 1000})
    path = work / "ue.json"
    path.write_text(json.dumps(ue), encoding="utf-8")
    command = ["ue-managed", "--validate-config", "--config", str(path), "--socket", str(work / "not-opened.sock"),
               "--registration-timeout-ms", str(budgets["registrationMilliseconds"]),
               "--control-timeout-ms", str(budgets["controlMilliseconds"]),
               "--stop-timeout-ms", str(budgets["stopMilliseconds"])]
    result = run(command)
    require(result.returncode == 0, "verified pair binary rejects registration-only CLI")
    requested = [dict(sst=sst, sd=sd) for sst, sd in sorted({(s['sst'], s['sd']) for s in services})]
    require(json.loads(result.stdout) == {"capability": REGISTRATION, "networkStarted": False,
            "maximumSessions": 1, "authorizedServices": services, "startupMode": "registration-only-v1",
            "sliceAuthorizationCapability": NSSAI_AUTHORIZATION, "requestedNssai": requested},
            "verified pair binary registration capability differs")
    ue["ue"]["authorizedServices"] = []
    path.write_text(json.dumps(ue), encoding="utf-8")
    require(run(command).returncode != 0, "verified pair binary accepts empty UE authorizations")
