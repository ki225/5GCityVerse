"""Verify native configuration revisions and their successor lineage."""
from __future__ import annotations
from backend.onprem.core.struct_digest import digest
from backend.onprem.domain.intents.bootstrap_continuation import require


def resident_successor(row, pin, expected_uid=None):
    """Reconstruct the pinned batch claim, then follow each charged Pod replacement."""
    payload = row['payload']
    origin = payload.get('replacement_origin')
    if (not isinstance(origin, dict) or not payload.get('registration_batch_id')
            or row['site_id'] is not None or row['owner_kind'] != 'bootstrap'
            or payload['request']['manifest']['kind'] != 'Pod'
            or type(origin.get('revision')) is not int or origin['revision'] >= row['revision']):
        return False
    mutable = {'native_pods','pod_uid','resource_version','readback_evidence_ref','readback_at',
               'resident_replacement','resident_replacement_history'}
    original = origin.get('payload')
    if not isinstance(original, dict) or not original.keys() <= mutable or not original.get('pod_uid'):
        return False
    stable = {k:v for k,v in payload.items() if k not in mutable and k != 'replacement_origin'}
    previous = dict(row, payload={**stable, **original}, updated_at=origin.get('updated_at'),
                    revision=origin['revision'], status='committed')
    uid = original['pod_uid']
    matched = digest(previous) == pin and expected_uid in (None, uid)
    history = payload.get('resident_replacement_history', [])
    if type(history) is not list:
        return False
    for index, step in enumerate([*history, payload.get('resident_replacement')]):
        if (type(step) is not dict or step.get('old_uid') != uid or not step.get('evidence_ref')
                or step.get('previous_readback', {}).get('pod_uid') != uid
                or step.get('previous_parent', {}).get('registrationBatchId') != payload['registration_batch_id']
                or step.get('previous_parent', {}).get('operationId') != row['operation_id']):
            return False
        if index and type(step.get('previous_claim_revision')) is int:
            # Recover the exact settled snapshot at this boundary, including
            # the original batch anchor and only the history then present.
            earlier = history[index - 1]
            readback = step['previous_readback']
            snapshot = dict(row, status='committed',
                revision=step['previous_claim_revision'], updated_at=step.get('previous_claim_updated_at'),
                payload={**stable, **readback, 'replacement_origin': origin,
                         'resident_replacement': earlier, 'resident_replacement_history': history[:index - 1]})
            matched = matched or (digest(snapshot) == pin and expected_uid in (None, uid))
        if step.get('phase') in {'create-ready','create-unknown','committed'} and not step.get('absence_evidence_ref'):
            return False
        if step.get('phase') == 'committed':
            if not step.get('new_uid') or step['new_uid'] == uid or not step.get('readback_evidence_ref'):
                return False
            uid = step['new_uid']
        elif (step is not payload['resident_replacement'] or row['status'] != 'dispatch_unknown'
              or step.get('phase') not in {'delete-ready','delete-unknown','create-ready','create-unknown'}):
            return False
    return (matched and row['status'] in {'committed','dispatch_unknown'} and payload.get('pod_uid') == uid and
            (row['status'] == 'committed') == (payload['resident_replacement']['phase'] == 'committed'))

def config_revision_lineage(claims, revisions):
    """Fold revisions in durable append order over immutable CREATEs.

    Callers read SQLite ORDER BY rowid; data bytes are not predecessor IDs.
    A legitimate rollback A -> B -> A followed by A -> C is not a branch.
    """
    originals = {row['id']: row for row in claims}
    effective = {key: row['payload']['request']['manifest'] for key, row in originals.items()}
    pending = list(revisions)
    require(len({row['id'] for row in pending}) == len(pending), 'Duplicate configuration revision lineage')
    for row in pending:
        claim = originals.get(row['claim_id'])
        request = row['payload']['request']
        before, desired = request['before_manifest'], request['desired_manifest']
        exact = claim is not None and request['claim_digest'] == 'sha256:' + digest(claim) \
            and request['expected_uid'] == claim['payload']['pod_uid']
        successor = claim is not None and resident_manager_readback_revision(before, desired) \
            and resident_successor(
                claim, request['claim_digest'].removeprefix('sha256:'), request['expected_uid'])
        require(row['status'] == 'committed' and (exact or successor),
            'Configuration revision original identity or committed closure differs')
        require(request['before_manifest'] == effective[row['claim_id']],
                'Configuration revision predecessor chain missing or ambiguous')
        require(adopted_config_revision(before, desired) or gnb_readiness_revision(before, desired) or (before.get('kind') == desired.get('kind') == 'ConfigMap' and before != desired
            and {k:v for k,v in before.items() if k not in {'data','binaryData'}} ==
                {k:v for k,v in desired.items() if k not in {'data','binaryData'}}),
            'Configuration revision lineage changes object identity')
        effective[row['claim_id']] = desired
    return effective

def smf_scope_revision(before, desired):
    """Identify an already applied SMF scope-only change for journal readback."""
    from copy import deepcopy
    try:
        if (before['kind'] != 'Deployment' or before['apiVersion'] != 'apps/v1'
                or before['metadata']['name'] != 'smf' or before['metadata']['namespace'] != 'free5gc-onprem'):
            return False
        restored = deepcopy(desired)
        def scope(manifest):
            rows = [env for c in manifest['spec']['template']['spec']['containers'] if c['name'] == 'smf'
                    for env in c['env'] if env['name'] == 'SMF_SESSION_QER_NETWORK_SCOPE']
            if len(rows) != 1 or set(rows[0]) != {'name', 'value'} or not isinstance(rows[0]['value'], str) or not rows[0]['value']:
                raise ValueError('Ambiguous SMF network scope')
            return rows[0]
        old, new = scope(before), scope(restored)
        if old == new:
            return False
        new['value'] = old['value']
        return restored == before
    except (KeyError, TypeError, ValueError):
        return False


def smf_readback_revision(before, desired):
    """An already applied scope repair or one immutable SMF image replacement."""
    if smf_scope_revision(before, desired):
        return True
    from copy import deepcopy
    import re
    try:
        if (before['kind'],before['metadata']['namespace'],before['metadata']['name']) != (
                'Deployment','free5gc-onprem','smf'):
            return False
        restored = deepcopy(desired)
        def container(obj):
            rows = [c for c in obj['spec']['template']['spec']['containers'] if c['name']=='smf']
            if len(rows) != 1:
                raise ValueError('Unique SMF container required')
            return rows[0]
        old = container(before)['image']
        new = container(restored)
        pinned = r'docker\.io/cityverse/free5gc-smf@sha256:[0-9a-f]{64}'
        if new['image'] == old or not all(re.fullmatch(pinned,image) for image in (old,new['image'])):
            return False
        new['image'] = old
        return restored == before
    except (KeyError, TypeError, ValueError):
        return False


def resident_manager_image_revision(before, image):
    """Derive a revision which changes only the resident traffic container image."""
    from copy import deepcopy
    import re
    try:
        metadata = before['metadata']
        if ((before['apiVersion'], before['kind'], metadata['namespace']) !=
                ('v1', 'Pod', 'free5gc-onprem')
                or metadata['annotations']['cityverse.io/ue-lifecycle-owner'] != 'resident-population'
                or metadata['labels']['cityverse.io/deployment-owner'] != 'bootstrap'):
            return None
        desired = deepcopy(before)
        traffic = [c for c in desired['spec']['containers'] if c['name'] == 'traffic']
        pinned = r'docker\.io/cityverse/traffic-manager@sha256:[0-9a-f]{64}'
        if len(traffic) != 1 or traffic[0]['image'] == image or not all(
                re.fullmatch(pinned, ref) for ref in (traffic[0]['image'], image)):
            return None
        traffic[0]['image'] = image
        return desired
    except (KeyError, TypeError, ValueError):
        return None


def resident_manager_readback_revision(before, desired):
    try:
        image, = (c['image'] for c in desired['spec']['containers'] if c['name'] == 'traffic')
    except (KeyError, TypeError, ValueError):
        return False
    return resident_manager_image_revision(before, image) == desired


def adopted_config_revision(before, desired):
    return smf_readback_revision(before, desired) or resident_manager_readback_revision(before, desired)


def gnb_readiness_revision(before, desired):
    """The one non-surging, read-only gNB probe repair; not general rollout."""
    from copy import deepcopy
    import re
    try:
        if (before['kind'] != 'Deployment' or desired['kind'] != 'Deployment'
                or before['apiVersion'] != 'apps/v1'
                or before['metadata']['namespace'] != 'free5gc-onprem'
                or not re.fullmatch(r'gnb-[a-z0-9-]+', before['metadata']['name'])
                or before['spec']['replicas'] != 1 or desired['spec']['replicas'] != 1
                or desired['spec']['strategy'] != {'type': 'Recreate'}):
            return False
        name = before['metadata']['name']
        old = before['spec']['template']['spec']['containers']
        new = desired['spec']['template']['spec']['containers']
        positions = [i for i, row in enumerate(old) if row.get('name') == name]
        readers = [row for row in old if row.get('name') == 'gnb-evidence']
        if len(positions) != 1 or len(readers) != 1 or len(old) != len(new):
            return False
        index = positions[0]
        if (old[index]['readinessProbe'] != {'tcpSocket': {'port': 31413},
                'initialDelaySeconds': 5, 'periodSeconds': 5}
                or new[index]['readinessProbe'] != {'httpGet': {'path': '/v1/evidence', 'port': 9083},
                    'initialDelaySeconds': 5, 'periodSeconds': 5, 'timeoutSeconds': 3}
                or readers[0]['command'] != ['python', '-m', 'backend.onprem.api.network.evidence_endpoint']
                or readers[0]['args'] != ['--role', 'gnb', '--host', '$(POD_IP)', '--port', '9083']
                or not re.fullmatch(r'[^@\s]+@sha256:[0-9a-f]{64}', readers[0]['image'])):
            return False
        restored = deepcopy(desired)
        restored['spec']['template']['spec']['containers'][index]['readinessProbe'] = deepcopy(old[index]['readinessProbe'])
        if 'strategy' in before['spec']:
            restored['spec']['strategy'] = deepcopy(before['spec']['strategy'])
        else:
            restored['spec'].pop('strategy', None)
        return restored == before and before != desired
    except (KeyError, TypeError, IndexError, AttributeError):
        return False
