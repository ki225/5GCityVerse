"""Pure native source, Pod incarnation and ownership identity facts."""
from __future__ import annotations

"""Product functions grouped by responsibility; composed by orchestration.composition.bootstrap."""
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault
from backend.onprem.core.time_codec import iso_datetime
from copy import deepcopy
import re


def _incarnation(pod, container, namespace):
    from backend.onprem.core.errors import EvidenceUnavailable
    meta, status = pod.get('metadata', {}), pod.get('status', {})
    rows = [r for r in status.get('containerStatuses', []) if r['name'] == container]
    if (meta.get('namespace') != namespace or not meta.get('uid') or meta.get('deletionTimestamp')
            or status.get('phase') != 'Running' or len(rows) != 1 or rows[0].get('ready') is not True
            or not rows[0].get('containerID') or not rows[0].get('imageID')
            or type(rows[0].get('restartCount')) is not int):
        raise EvidenceUnavailable('Current commissioned RAN incarnation unavailable')
    return (meta['uid'], rows[0]['containerID'], rows[0]['imageID'], rows[0]['restartCount'])


def select_unique_pod(inventory, *, app=None, nf=None, role=None, runtime=None):
    matches = []
    for pod in inventory:
        meta = pod.get("metadata", {})
        labels = meta.get("labels", {})
        if meta.get("deletionTimestamp"):
            continue
        if all(wanted is None or labels.get(key) == wanted for key, wanted in (
                ("app.kubernetes.io/name", app), ("nf", nf),
                ("cityverse.io/role", role), ("cityverse.io/runtime", runtime))):
            matches.append(pod)
    if len(matches) != 1 or not isinstance(matches[0].get("metadata", {}).get("name"), str):
        raise ValueError("Pod inventory is ambiguous or incomplete")
    return matches[0]


def pod_incarnation(pod, *, name, container, namespace, now):
    """The existing daily native observer's exact container identity contract."""
    meta, status = pod["metadata"], pod["status"]
    rows = [c for c in status.get("containerStatuses", []) if c.get("name") == container]
    if (meta.get("name") != name or meta.get("namespace") != namespace or meta.get("deletionTimestamp")
            or status.get("phase") != "Running" or len(rows) != 1 or rows[0].get("ready") is not True):
        raise ValueError("Pod incarnation unavailable")
    c = rows[0]
    identity = {"podUid": meta.get("uid"), "containerId": c.get("containerID"), "imageId": c.get("imageID"),
                "restartCount": c.get("restartCount"), "startedAt": c.get("state", {}).get("running", {}).get("startedAt")}
    if (any(not isinstance(identity[k], str) or not identity[k] for k in ("podUid", "containerId", "imageId", "startedAt"))
            or type(identity["restartCount"]) is not int or identity["restartCount"] < 0
            or re.fullmatch(r".+@sha256:[0-9a-f]{64}", identity["imageId"]) is None):
        raise ValueError("Pod incarnation malformed")
    stamp = iso_datetime(identity["startedAt"])
    if stamp.tzinfo is None or stamp.timestamp() > now + 1:
        raise ValueError("Pod incarnation clock invalid")
    return identity


def cohort_fingerprint(snapshot):
    from backend.onprem.domain.evidence.sessions import IDENTITY_FIELDS
    from backend.onprem.domain.evidence.sessions import V2
    from backend.onprem.core.json_codec import canonical_sha256
    from backend.onprem.domain.evidence.sessions import session_rows
    if snapshot.get('schemaVersion') == V2:
        rows = sorted(({k: r.get(k) for k in IDENTITY_FIELDS + ('scenario',)}
                       for r in session_rows(snapshot)), key=lambda r: r['sessionKey'])
        value = {'roundId': snapshot.get('roundId'), 'generation': snapshot.get('generation'),
                 'policyRevision': snapshot.get('policyRevision'), 'populationRevision': snapshot.get('populationRevision', 0),
                 'schemaVersion': V2, 'perSession': rows}
        return canonical_sha256(value)
    fields = ("supi", "scenario", "slice", "sessionId", "podUid", "ueIp", "tun", "upf", "upfEpoch",
              "smContextRef", "pfcpSeid", "dnn", "sst", "sd")
    rows = sorted(({k: r.get(k) for k in fields} for r in snapshot.get("perUe", [])), key=lambda r: r["supi"])
    value = {"roundId": snapshot.get("roundId"), "generation": snapshot.get("generation"),
             "policyRevision": snapshot.get("policyRevision"), "perUe": rows}
    return canonical_sha256(value)


def canonical_fru_imsi(value):
    """Return the 15-digit FRU IMSI, accepting only its two wire formats."""
    if not isinstance(value, str):
        raise ValueError('Free-RAN IMSI malformed')
    match = re.fullmatch(r'(?:imsi-)?([0-9]{15})', value)
    if not match:
        raise ValueError('Free-RAN IMSI malformed')
    return match.group(1)


def device_pod_identity(actual,expected,created,*,namespace,now):
    from backend.onprem.core.errors import EvidenceUnavailable
    from backend.onprem.core.time_codec import seconds
    meta,status=actual.get('metadata',{}),actual.get('status',{})
    emeta=expected['metadata']
    if not meta.get('uid') or meta.get('deletionTimestamp') or status.get('phase')!='Running':
        raise EvidenceUnavailable('Native device Pod is not ready')
    if (meta.get('name')!=emeta['name'] or meta.get('namespace')!=namespace
        or any(meta.get('labels',{}).get(k)!=v for k,v in emeta['labels'].items())
        or any(meta.get('annotations',{}).get(k)!=v for k,v in emeta['annotations'].items())):
        raise EvidenceConflict('Native device Pod ownership mismatch')
    born=seconds(meta.get('creationTimestamp'))
    if not created<=born<=now:
        raise EvidenceConflict('Native device Pod predates allocation')
    spec,reference=actual.get('spec',{}),expected['spec']
    for key in ('restartPolicy','automountServiceAccountToken','nodeSelector','volumes'):
        if spec.get(key)!=reference.get(key):
            raise EvidenceIntegrityFault('Native device Pod security or volume specification changed')
    if any(spec.get(key) for key in ('hostNetwork','hostPID','hostIPC','shareProcessNamespace','ephemeralContainers','hostAliases')):
        raise EvidenceIntegrityFault('Native device Pod namespace overlay forbidden')
    for category,status_key in (('containers','containerStatuses'),('initContainers','initContainerStatuses')):
        actual_rows={c['name']:c for c in spec.get(category,[])}
        wanted={c['name']:c for c in reference.get(category,[])}
        if set(actual_rows)!=set(wanted):
            raise EvidenceIntegrityFault('Native device container overlay forbidden')
        statuses={c['name']:c for c in status.get(status_key,[])}
        for name,row in wanted.items():
            observed=actual_rows[name]
            if not sealed_container_fields(observed,row,('image','command','args','env','envFrom','volumeMounts','securityContext','resources')):
                raise EvidenceIntegrityFault('Native device sealed container specification changed')
            state=statuses.get(name,{})
            digest=row['image'].split('@')[-1]
            if not state.get('imageID') or state.get('restartCount')!=0:
                raise EvidenceUnavailable('Native device container incarnation unavailable')
            if not digest.startswith('sha256:') or not str(state['imageID']).endswith(digest):
                raise EvidenceIntegrityFault('Native device image differs from sealed specification')
            if category=='initContainers':
                terminated=state.get('state',{}).get('terminated',{})
                if terminated.get('exitCode')!=0 or not born<=seconds(terminated.get('finishedAt'))<=now:
                    raise EvidenceUnavailable('Native device credential/config init incomplete')
            elif state.get('ready') is not True or not state.get('containerID') or not state.get('state',{}).get('running'):
                raise EvidenceUnavailable('Native device container not running')
    ue={c['name']:c for c in status['containerStatuses']}['ue']
    return {'podUid':meta['uid'],'containerId':ue['containerID'],'created':born}



def sealed_container_fields(observed,wanted,fields):
    actual,expected=deepcopy(observed),deepcopy(wanted)
    for value in (actual,expected):
        if not value.get('resources'):value['resources']={}
        for row in value.get('env',[]):
            ref=row.get('valueFrom',{}).get('fieldRef')
            if ref is not None:ref.setdefault('apiVersion','v1')
    if expected.get('command')==['/usr/local/bin/cityverse-traffic-manager']:
        # Ignore removed management credential fields in already commissioned Pods.
        for value in (actual, expected):
            value['env'] = [r for r in value.get('env', [])
                            if r.get('name') != 'CITYVERSE_TRAFFIC_MANAGER_TOKEN']
    return all(actual.get(key)==expected.get(key) for key in fields)

FREE_RAN_SOURCE='native-free-ran-ue-single-session/v2'
UERANSIM_SOURCE='native-ueransim-device-sessions/v1'
