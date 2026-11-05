"""Retire a failed or cancelled pre-traffic cohort after namespace deletion.

This is offline cleanup evidence, not registration, PDU or native-zero evidence.
All attached stores must use rollback journals on one local filesystem so SQLite
can atomically commit the generation, round and population through a superjournal.
"""
from contextlib import closing
import hashlib
import json
import math
from pathlib import Path
import sqlite3
import time

from backend.onprem.runtime.ue import blank_status

ZERO = dict.fromkeys(('embb', 'urllc', 'mmtc', 'v2x'), 0)


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def sealed_json(path, expected):
    raw = Path(path).read_bytes()
    if len(raw) > 8 * 1024 * 1024 or digest(raw) != expected:
        raise ValueError('Evidence checksum/size differs')
    return json.loads(raw)


def check_teardown(receipt, inventory, *, context, namespace, namespace_uid, now):
    old = receipt.get('namespace', {}).get('metadata', {})
    if (old.get('name') != namespace or old.get('uid') != namespace_uid
            or old.get('labels', {}).get('cityverse.io/platform') != 'kubeadm'
            or receipt.get('context') != context):
        raise ValueError('Teardown namespace UID/context differs')
    ended = receipt.get('completedAt')
    if type(ended) not in (int, float) or not math.isfinite(ended) or not 0 <= now - ended <= 86400:
        raise ValueError('Teardown receipt missing or older than 24 hours')
    steps = receipt.get('steps', [])
    for name in ('stop-controllers', 'stop-applications', 'teardown-network', 'remove-host-network'):
        matches = [r for r in steps if r.get('name') == name]
        if len(matches) != 1 or matches[0].get('exit') != 0:
            raise ValueError('Complete successful owned teardown required')
    command = next(r['command'] for r in steps if r['name'] == 'teardown-network')
    for flag, expected in (('--namespace', namespace), ('--namespace-uid', namespace_uid), ('--context', context)):
        if command.count(flag) != 1 or command[command.index(flag) + 1] != expected:
            raise ValueError('Teardown command ownership differs')
    if '--apply' not in command or '--remove-stopped-sandboxes' not in command:
        raise ValueError('Namespace and sandbox cleanup was not applied')
    if any(r.get('metadata', {}).get('name') == namespace for r in receipt.get('post_namespaces', {}).get('items', [])):
        raise ValueError('Teardown did not establish namespace disappearance')
    if receipt.get('post_namespaces', {}).get('kind') != 'List':
        raise ValueError('Final namespace inventory missing')
    pods = [r['metadata'] for r in inventory.get('items', []) if r.get('metadata', {}).get('namespace') == namespace]
    if not pods or any(not p.get('uid') or not p.get('name') for p in pods):
        raise ValueError('Original namespace Pod UID inventory required')
    if len({p['uid'] for p in pods}) != len(pods) or len({p['name'] for p in pods}) != len(pods):
        raise ValueError('Duplicate old Pod identity')
    return pods


def check_native_absence(namespaces, pods, sandboxes, containers, *, namespace, namespace_uid, old_pods):
    current = [r for r in namespaces['items'] if r.get('metadata', {}).get('name') == namespace]
    if len(current) > 1 or any(r['metadata'].get('uid') in (None, namespace_uid) for r in current):
        raise ValueError('Original namespace still exists or has unknown UID')
    old_uids = {p['uid'] for p in old_pods}
    for pod in pods['items']:
        meta = pod.get('metadata', {})
        if (meta.get('uid') in old_uids or meta.get('labels', {}).get('cityverse.io/managed-by') == 'onprem-ue-controller'
                or meta.get('namespace') == namespace and meta.get('name', '').startswith('cv-ue-')):
            raise ValueError('Old resource or active UE Pod still exists')
    for pod in sandboxes['items']:
        meta = pod.get('metadata', {})
        if meta.get('uid') in old_uids or meta.get('namespace') == namespace and meta.get('name', '').startswith('cv-ue-'):
            raise ValueError('Old resource or UE CRI sandbox still exists')
    for container in containers['containers']:
        labels = container.get('labels', {})
        if (labels.get('io.kubernetes.pod.uid') in old_uids
                or labels.get('io.kubernetes.pod.namespace') == namespace
                and labels.get('io.kubernetes.pod.name', '').startswith('cv-ue-')):
            raise ValueError('Old resource or UE CRI container still exists')
    return {'namespaceUidNow': current[0]['metadata']['uid'] if current else None,
            'oldPodUidsAbsent': sorted(old_uids), 'checkedAt': time.time()}


def tables(db, schema):
    return {r[0] for r in db.execute(f"SELECT name FROM {schema}.sqlite_master WHERE type='table'")}


def check_database_ownership(db, *, generation, round_id, owner, old_pods):
    current = db.execute('SELECT id,desired,allocation,status FROM main.generations ORDER BY id DESC LIMIT 1').fetchone()
    if not current or current[0] != generation:
        raise ValueError('Current generation changed')
    allocation = json.loads(current[2])
    if not allocation or any('device' not in r for r in allocation):
        raise ValueError('Exact nonempty resident generation required')
    for table in ('ue_held_reservation', 'ue_population_current', 'ue_owned_drain_current', 'ue_owned_normal_stop'):
        if db.execute(f'SELECT 1 FROM main.{table} LIMIT 1').fetchone():
            raise ValueError('Native reservation/population/drain still holds authority')
    for table in tables(db, 'main'):
        if table.startswith(('ue_exceptional_', 'ue_unstarted_', 'ue_unestablished_', 'ue_host_', 'ue_unrecorded_')):
            if db.execute(f'SELECT 1 FROM main."{table}" LIMIT 1').fetchone():
                raise ValueError('Exceptional native recovery must finish first')
    live_rounds = db.execute('SELECT round_id,request_id,snapshot FROM scenario.rounds WHERE released=0').fetchall()
    if len(live_rounds) != 1 or live_rounds[0][:2] != (round_id, owner):
        raise ValueError('Exact sole unreleased round required')
    snapshot = json.loads(live_rounds[0][2])
    if (snapshot.get('generation') != generation or snapshot.get('stage') != 'cleaning'
            or snapshot.get('executionOutcome') not in {'failed', 'cancelled'}
            or any(a.get('kind') not in {'ue_allocation', 'execution_failure'} for a in snapshot.get('actions', []))):
        raise ValueError('Only failed or cancelled pre-traffic scenarios can use deleted-network recovery')
    if snapshot['executionOutcome'] == 'cancelled':
        allocations = [a for a in snapshot.get('actions', []) if a.get('kind') == 'ue_allocation']
        failures = [a for a in snapshot.get('actions', []) if a.get('kind') == 'execution_failure']
        if (len(allocations) != 1 or len(failures) != 1
                or snapshot.get('cleanupStatus') != 'blocked'
                or failures[0].get('stage') not in {'preflight', 'allocating', 'registering', 'establishing_pdu', 'verifying_connectivity'}
                or any(allocations[0].get(k) is not False for k in ('installed', 'effectVerified'))
                or any(failures[0].get(k) is not False for k in ('requested', 'accepted', 'installed', 'effectVerified'))
                or snapshot.get('measurements') or snapshot.get('latestCompletedObservation')
                or snapshot.get('policyRevision', 0) != 0):
            raise ValueError('Cancelled recovery requires explicit uninstalled pre-traffic execution evidence')
    plans = db.execute("SELECT owner,generation,phase,record FROM main.city_resident_native WHERE phase!='released'").fetchall()
    if len(plans) != 1 or plans[0][:2] != (owner, generation) or plans[0][2] != 'installed':
        raise ValueError('Exact installed resident journal required')
    plan = json.loads(plans[0][3])
    expected = {r['device']['device_id']: r['supi'] for r in allocation}
    if len(expected) != len(allocation) or {r['device']['device_id']: r['supi'] for r in plan['records']} != expected:
        raise ValueError('Native device inventory changed')
    names = {p['name'] for p in old_pods}
    if any(f"cv-ue-g{generation}-{r['podIndex']}" not in names for r in allocation):
        raise ValueError('Teardown Pod inventory does not cover the native allocation')
    population = db.execute("SELECT owner,status FROM population.city_population_owners WHERE status!='released'").fetchall()
    if population != [(owner, 'quarantined')]:
        raise ValueError('Exact sole quarantined population owner required')
    members = db.execute('SELECT a.device_id,r.value FROM population.city_population_allocations a '
                         'JOIN population.city_residents r ON r.device_id=a.device_id WHERE a.owner=?', (owner,)).fetchall()
    if ({r[0]: json.loads(r[1])['supi'] for r in members} != expected
            or len(members) != len(expected)
            or db.execute('SELECT 1 FROM population.city_population_allocations WHERE owner!=? LIMIT 1', (owner,)).fetchone()):
        raise ValueError('Resident lease or subscription identity changed')
    if (snapshot.get('fixedPopulation', {}).get('owner') != owner
            or {a['deviceId']: a['supi'] for a in snapshot.get('fixedPopulation', {}).get('allocations', [])} != expected):
        raise ValueError('Round resident allocation changed')
    for table in ('leases', 'policy_claims', 'qos_claims', 'qos_effective', 'qos_policy_definitions',
                  'session_admission_resources', 'intent_traffic_resources', 'fleet_closing', 'scenario_attachments',
                  'native_path_current_profiles', 'city_placement_plans'):
        if db.execute(f'SELECT 1 FROM intent.{table} LIMIT 1').fetchone():
            raise ValueError('Intent/resource authority still active')
    if (db.execute("SELECT 1 FROM intent.intents WHERE state NOT IN ('needs_definition','rejected','expired','released','failed') LIMIT 1").fetchone()
            or db.execute("SELECT 1 FROM intent.operations WHERE status NOT IN ('completed','failed','needs_definition','cancelled') LIMIT 1").fetchone()):
        raise ValueError('Intent or operation still active')
    if 'scenario_submissions' in tables(db, 'scenario') and db.execute(
            "SELECT 1 FROM scenario.scenario_submissions WHERE state IN ('queued','dispatching','blocked') LIMIT 1").fetchone():
        raise ValueError('Queued scenario authority still active')
    return current, snapshot, plan


def reconcile(paths, *, generation, round_id, owner, old_pods, proof_sha256, inventory_sha256,
              namespace_uid, native_check, backup_directory=None, apply=False):
    """Caller holds the backend OS fence and verifies stopped controller records."""
    resolved = {key: Path(value).resolve(strict=True) for key, value in paths.items()}
    if len(set(resolved.values())) != 4 or len({p.stat().st_dev for p in resolved.values()}) != 1:
        raise ValueError('Four distinct stores on one filesystem required')
    db = sqlite3.connect(resolved['main'], timeout=5)
    try:
        for schema in ('scenario', 'population', 'intent'):
            db.execute(f'ATTACH DATABASE ? AS {schema}', (str(resolved[schema]),))
        for schema in resolved:
            if db.execute(f'PRAGMA {schema}.journal_mode').fetchone()[0].lower() != 'delete':
                raise ValueError('Atomic recovery requires existing DELETE journals; do not change modes here')
            db.execute(f'PRAGMA {schema}.synchronous=FULL')
        db.execute('BEGIN IMMEDIATE')
        if 'city_deleted_network_recoveries' in tables(db, 'main'):
            old = db.execute('SELECT receipt FROM city_deleted_network_recoveries WHERE old_namespace_uid=?', (namespace_uid,)).fetchone()
            if old:
                receipt = json.loads(old[0])
                if (receipt['previousGeneration'], receipt['roundId'], receipt['owner'], receipt['proofSha256'], receipt['inventorySha256']) != (
                        generation, round_id, owner, proof_sha256, inventory_sha256):
                    raise ValueError('Recovery replay scope changed')
                native_check()
                return receipt
        original, snapshot, plan = check_database_ownership(db, generation=generation, round_id=round_id, owner=owner, old_pods=old_pods)
        old_snapshot = json.dumps(snapshot)
        native = native_check()
        if not apply:
            return {'dryRun': True, 'previousGeneration': generation, 'roundId': round_id,
                    'deviceCount': len(plan['records']), 'native': native}
        backup = Path(backup_directory)
        backup.mkdir(mode=0o700, parents=False, exist_ok=False)
        for key, file in resolved.items():
            with closing(sqlite3.connect(f'file:{file.as_posix()}?mode=ro', uri=True)) as source, closing(sqlite3.connect(backup / (key + '.sqlite3'))) as target:
                source.backup(target)
            (backup / (key + '.sqlite3')).chmod(0o600)
        native = native_check()  # New native writes during backup must block commit.
        created = time.time()
        cursor = db.execute('INSERT INTO main.generations(desired,allocation,created,status) VALUES(?,?,?,?)',
                            (json.dumps(ZERO), '[]', created, '{}'))
        new_generation = cursor.lastrowid
        status = blank_status(new_generation, ZERO)
        receipt = {'schemaVersion': 'cityverse.deleted-network-recovery/v1', 'previousGeneration': generation,
                   'zeroGeneration': new_generation, 'roundId': round_id, 'owner': owner,
                   'oldNamespaceUid': namespace_uid, 'proofSha256': proof_sha256,
                   'inventorySha256': inventory_sha256, 'native': native, 'committedAt': created,
                   'nativeZeroVerified': False, 'backupDirectory': str(backup),
                   'previousGenerationSha256': digest(json.dumps(original).encode()),
                   'previousRoundSha256': digest(json.dumps(snapshot, sort_keys=True).encode()),
                   'verifiedDeviceIds': sorted(r['device']['device_id'] for r in plan['records'])}
        status['deletedNetworkRecovery'] = {'oldNamespaceUid': namespace_uid, 'nativeZeroVerified': False}
        db.execute('UPDATE main.generations SET status=? WHERE id=?', (json.dumps(status), new_generation))
        plan.update(phase='released', deletedNetworkRecovery=receipt)
        db.execute("UPDATE main.city_resident_native SET phase='released',record=? WHERE owner=?", (json.dumps(plan), owner))
        db.execute('DELETE FROM population.city_population_allocations WHERE owner=?', (owner,))
        db.execute("UPDATE population.city_population_owners SET status='released',reason='verified_namespace_deleted' WHERE owner=?", (owner,))
        db.execute('UPDATE population.city_population_meta SET allocation_revision=allocation_revision+1 WHERE singleton=1')
        snapshot.update(stage='completed', cleanupStatus='verified', sequence=snapshot['sequence'] + 1,
                        releaseProof={'trafficStopped': True, 'policiesAbsent': True, 'rulesRestored': True,
                                      'uesReleased': True, 'podsAbsent': True, 'deletedNetworkRecovery': receipt})
        db.execute('UPDATE scenario.rounds SET snapshot=?,released=1 WHERE round_id=?', (json.dumps(snapshot), round_id))
        db.execute('CREATE TABLE IF NOT EXISTS main.city_deleted_network_recoveries '
                   '(old_namespace_uid TEXT PRIMARY KEY,receipt TEXT NOT NULL,old_generation TEXT NOT NULL,old_round TEXT NOT NULL)')
        db.execute('INSERT INTO main.city_deleted_network_recoveries VALUES(?,?,?,?)',
                   (namespace_uid, json.dumps(receipt, sort_keys=True), json.dumps(original), old_snapshot))
        db.commit()
        return receipt
    except BaseException:
        db.rollback()
        raise
    finally:
        db.close()
