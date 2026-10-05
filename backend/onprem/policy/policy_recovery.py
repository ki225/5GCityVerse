"""Exceptional scoped cleanup from complete, identity-fenced official PCF logs.

Not a public evidence-ingestion API. Callers must supply read-only live collectors;
the failed notification remains failed, even when resource cleanup is proven.
"""
from datetime import datetime
import hashlib
import hmac
import json
import re

from backend.onprem.policy.policy import PolicyBlocked


def validate_official_log_chain(record, raw_logs):
    """Derive IDs only from official events; never infer an app-session sequence."""
    events=[]
    for line in re.sub(r"\x1b\[[0-9;]*m", "", raw_logs).splitlines():
        try:
            at=datetime.fromisoformat(line.split()[0].replace("Z", "+00:00")).timestamp()
        except (ValueError, IndexError):
            continue
        events.append((at,line))
    if not events or min(at for at,_ in events) >= record["createdAt"]:
        raise PolicyBlocked("Full current-container log coverage must precede intent")
    recent=[(at,line) for at,line in events if at>=record["createdAt"]]
    bindings=[(at,line) for at,line in recent if "Session Binding Success - UeIpv4[" in line]
    creates=[(at,re.search(r"App Session Id\[([^]]+)\] Create",line).group(1))
             for at,line in recent if re.search(r"App Session Id\[([^]]+)\] Create",line)]
    posts=[(at,line) for at,line in recent if re.search(r"\| POST\s+\| /npcf-policyauthorization/v1/app-sessions \|",line)]
    terminations=[(at,line) for at,line in recent if "Send App Session Termination Failed[Post \"" in line]
    deletes=[(at,re.search(r"/npcf-smpolicycontrol/v1/sm-policies/([^ /]+)/delete",line).group(1))
             for at,line in recent if "| 204 |" in line and re.search(r"\| POST\s+\| /npcf-smpolicycontrol/v1/sm-policies/([^ /]+)/delete",line)]
    if any(len(value)!=1 for value in (bindings,creates,posts,terminations,deletes)):
        raise PolicyBlocked("Official event chain is incomplete or ambiguous")
    if "UeIpv4["+record["binding"]["ip"]+"]" not in bindings[0][1] or "| 201 |" not in posts[0][1]:
        raise PolicyBlocked("Official create binding/status mismatch")
    if not creates[0][1].startswith(record["binding"]["supi"]+"-") or not re.fullmatch(r"[A-Za-z0-9_.:-]+",creates[0][1]):
        raise PolicyBlocked("Official app-session identity mismatch")
    uri=re.search(r'Send App Session Termination Failed\[Post "([^"]+)"',terminations[0][1]).group(1)
    if not hmac.compare_digest(uri,record["request"]["ascReqData"]["notifUri"]):
        raise PolicyBlocked("Official callback capability does not identify this action")
    baseline_smf=record.get("baseline",{}).get("native",{}).get("smf",{})
    if (baseline_smf.get("Supi")!=record["binding"]["supi"] or
            deletes[0][1]!=record["binding"]["supi"]+"-"+str(baseline_smf.get("PDUSessionID"))):
        raise PolicyBlocked("Official SM-policy deletion does not match known PDU")
    times=[value[0][0] for value in (bindings,creates,posts,terminations,deletes)]
    if times!=sorted(times) or len(set(times))!=len(times):
        raise PolicyBlocked("Official event ordering is invalid")
    return {"appSessionId":creates[0][1],"smPolicyId":deletes[0][1],"eventTimes":times,
            "coverageStartedAt":min(at for at,_ in events),"exactCallbackCapabilityMatched":True,
            "rawLogsSha256":hashlib.sha256(raw_logs.encode()).hexdigest(),"notificationSucceeded":False}


def finalize_official_log_cleanup(adapter, action_id, expected_epoch, collect_pcf, native_release_guard):
    """Refresh official logs, dual GET absence, and post-check native release.

    `collect_pcf` is an internal actual Kubernetes collector, not supplied JSON.
    expected_epoch must be retained pre-fault identity, not today's substituted Pod.
    """
    record=adapter.journal.get(action_id)
    if record["state"]!="outcome_unknown" or record.get("uri"):
        raise PolicyBlocked("Only the unresolved URI-less action may use log recovery")
    started=adapter.clock()
    def collect():
        current=collect_pcf()
        if (current["podUid"]!=expected_epoch["podUid"] or current["imageId"]!=expected_epoch["imageId"]
                or current["startedAt"]!=expected_epoch["startedAt"] or current["restartCount"]!=0
                or current.get("completeCurrentContainerLogs") is not True):
            raise PolicyBlocked("PCF source epoch or full-log collection changed")
        if datetime.fromisoformat(current["startedAt"].replace("Z","+00:00")).timestamp()>=record["createdAt"]:
            raise PolicyBlocked("PCF epoch does not cover original intent")
        return validate_official_log_chain(record,current["logs"])
    proof=collect()
    uri=adapter._uri(adapter.resource_base+"/app-sessions/"+proof["appSessionId"])
    code,_,raw=adapter.transport("GET",adapter._transport_uri(uri),None,adapter.token)
    try:missing=json.loads(raw).get("cause")=="APPLICATION_SESSION_CONTEXT_NOT_FOUND"
    except (ValueError,AttributeError):missing=False
    if code!=404 or not missing:
        raise PolicyBlocked("Official observed app-session resource is not absent")
    sm_url=adapter.base.removesuffix("/npcf-policyauthorization/v1")+"/npcf-smpolicycontrol/v1/sm-policies/"+proof["smPolicyId"]
    code,_,raw=adapter.transport("GET",sm_url,None,adapter.token)
    try:missing=json.loads(raw).get("cause")=="CONTEXT_NOT_FOUND"
    except (ValueError,AttributeError):missing=False
    if code!=404 or not missing:
        raise PolicyBlocked("Official observed SM-policy association is not absent")
    refreshed=collect()
    if any(refreshed[k]!=proof[k] for k in ("appSessionId","smPolicyId","eventTimes")) or native_release_guard(record,started) is not True:
        raise PolicyBlocked("Fresh native scoped release or event continuity unproven")
    return adapter.journal.transition(action_id,{"outcome_unknown"},"released",uri=uri,releasedAt=adapter.clock(),
        recovery="independently-reviewed-official-log-correlation-and-native-release",recoveryEvidence=refreshed,
        callbackRecoveryPassed=False,originalFaultOutcome="failed-h2c-notification",
        reason="Scoped cleanup proven from official logs; original callback attempt failed")
