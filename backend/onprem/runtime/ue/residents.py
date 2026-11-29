"""Journalled resident birth/reuse, preserving existing native UE sessions.

The city roster grants identities, never registration evidence. All readiness
continues through the existing native collector and strict V2 verifier.
"""
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
from backend.onprem.core.time_codec import EVIDENCE_WINDOW, UE_UPF_WINDOW, age_fresh, is_fresh
from backend.onprem.storage.core import sql_runtime as runtime_sql
from backend.onprem.storage.ue import records as state_records
from copy import deepcopy
import asyncio
import hashlib
import json
import time
from uuid import uuid4

from backend.onprem.core.settings import SLICES, BASE_IMSI
from backend.onprem.domain.evidence.ue import blank_status
from backend.onprem.core.time_codec import seconds, timestamp


class NativeResidentReconciler:
    def __init__(self, controller, *, initialize=True):
        self.controller = controller
        self.store = controller.store
        with self.store.connect() as db:
            if initialize:
                state_records.execute(db, runtime_sql.Query.CREATE_CITY_RESIDENT_NATIVE_INIT)
                state_records.execute(db, runtime_sql.Query.CREATE_CITY_RESIDENT_MIGRATIONS_INIT)
            else:
                for name in ('city_resident_native', 'city_resident_migrations'):
                    if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone() is None:
                        raise EvidenceIntegrityFault('Existing resident journal required')

    async def adopt_current(self, ownership_guard):
        """Explicit legacy-authority handoff, without changing identities/proof.

        The caller's durable idle/restoration guard must reject active or uncertain
        round/intent ownership. Archive+marker commit atomically; an interrupted
        roster initialization can replay this handoff on the same generation.
        """
        if not callable(ownership_guard) or asyncio.iscoroutinefunction(ownership_guard):
            raise EvidenceIntegrityFault('Durable resident migration ownership guard required')
        async with self.controller._lock:
            self.controller._assert_startup_not_quarantined()
            self.store.assert_no_active_exceptional()
            ownership_guard()
            current=self.store.current()
            if not current:
                raise EvidenceUnavailable('Native generation initialization required')
            with self.store.connect() as db:
                row=state_records.execute(db, runtime_sql.Query.SELECT_UE_POPULATION_CURRENT_READ).fetchone()
                record=json.loads(row[0]) if row else None
                archive=state_records.execute(db, runtime_sql.Query.SELECT_CITY_RESIDENT_MIGRATIONS_IS_ADOPTED, (current['generation'],)).fetchone()
            if not current.get('populationRevision',0):
                return {'generation':current['generation'],'migrated':False}
            if not record or record.get('generation')!=current['generation']:
                raise EvidenceIntegrityFault('Current native population authority missing')
            if record.get('residentSuperseded'):
                if not archive or archive[0]!=record['residentSuperseded'].get('sourceDigest'):
                    raise EvidenceIntegrityFault('Resident migration archive mismatch')
                return {'generation':current['generation'],'migrated':True,'sourceDigest':archive[0]}
            if (record.get('delta') or {}).get('state') not in {None,'committed','expired'}:
                raise EvidenceConflict('Unresolved dynamic population operation prevents resident migration')
            if any(v.get('state') in {'reserved','dispatched','uncertain'} for v in record.get('writes',{}).values() if isinstance(v,dict)):
                raise EvidenceUnavailable('Uncertain native population dispatch prevents migration')
            if record.get('births')!=current['allocation']:
                raise EvidenceConflict('Dynamic population birth inventory does not match current generation')
            native=await asyncio.to_thread(self.controller.adapter.observe,current['generation'])
            from backend.onprem.domain.evidence.ue import verified_device_state
            verified_device_state(current,native,now=time.time(),maximum_age=self.controller.verifier.max_age)
            # Actual PDU/process evidence remains original, not relabelled.
            encoded=json.dumps(record,sort_keys=True)
            digest=hashlib.sha256(encoded.encode()).hexdigest()
            with self.store.connect() as db:
                state_records.execute(db, runtime_sql.Query.BEGIN_TRANSACTION_TRANSACTION)
                self.store._assert_recovery_clear(db,require_fresh=True)
                ownership_guard()
                actual=state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_ADOPT_CURRENT).fetchone()
                original=state_records.execute(db, runtime_sql.Query.SELECT_UE_POPULATION_CURRENT_READ).fetchone()
                if (actual[0]!=current['generation'] or json.loads(actual[1])!=current['allocation']
                        or not original or json.loads(original[0])!=record):
                    raise EvidenceUnavailable('Native population changed during resident migration')
                state_records.execute(db, runtime_sql.Query.INSERT_CITY_RESIDENT_MIGRATIONS_ADOPT_CURRENT, (current['generation'],record['revision'],encoded,json.dumps(native,sort_keys=True),digest))
                record['residentSuperseded']={'sourceDigest':digest,'sourceRevision':record['revision'],
                    'generation':current['generation'],'nativeObservedAt':native['observedAt']}
                state_records.execute(db, runtime_sql.Query.UPDATE_UE_POPULATION_CURRENT_ADOPT_CURRENT, (json.dumps(record,sort_keys=True),))
            return {'generation':current['generation'],'migrated':True,'sourceDigest':digest}

    def _plans(self, generation):
        with self.store.connect() as db:
            return [json.loads(r[0]) for r in state_records.execute(db, runtime_sql.Query.SELECT_CITY_RESIDENT_NATIVE_PLANS, (generation,))]

    def released_plan(self, owner, generation):
        """Read the terminal lease journal by exact owner, including its lineage."""
        with self.store.connect() as db:
            row = state_records.execute(db, runtime_sql.Query.SELECT_CITY_RESIDENT_NATIVE_RELEASE,
                                        (owner,)).fetchone()
        if row is None:
            return None
        plan = json.loads(row[0])
        return plan if (plan.get('owner') == owner and plan.get('generation') == generation
                        and plan.get('phase') == 'released') else None

    def _latest_released_bindings(self, generation):
        """Use only the latest released owner as the previous PDU lineage."""
        latest = {}
        with self.store.connect() as db:
            released = [json.loads(r[0]) for r in state_records.execute(db,
                runtime_sql.Query.SELECT_CITY_RESIDENT_NATIVE_RELEASED_BINDINGS, (generation,))]
        for plan in released:
            if type(plan.get('releasedAt')) not in (int, float):
                continue
            for device_id, binding in plan.get('lastBindings', {}).items():
                if device_id not in latest or plan['releasedAt'] > latest[device_id][0]:
                    latest[device_id] = (plan['releasedAt'], binding)
        return {device_id: value for device_id, (_, value) in latest.items()}

    @staticmethod
    def _published_bindings(snapshot, planned):
        """Pin a round's verified PDU identity; missing proof forbids reuse."""
        published = snapshot.get('perSession')
        published = published if isinstance(published, list) else []
        fields = ('sessionKey', 'upf', 'nativeUpfId', 'upfEpoch',
                  'podUid', 'containerId', 'processEpoch')
        bindings = {}
        for device_id, resident in planned.items():
            matches = [r for r in published if isinstance(r, dict)
                       and r.get('deviceId') == device_id
                       and r.get('supi') == resident['supi']]
            bindings[device_id] = ({key: matches[0][key] for key in fields}
                if len(matches) == 1 and all(isinstance(matches[0].get(key), str)
                    and matches[0][key] for key in fields) else None)
        return bindings

    def is_adopted(self, current):
        if not current or not current.get('populationRevision',0):
            return False
        with self.store.connect() as db:
            record=state_records.execute(db, runtime_sql.Query.SELECT_UE_POPULATION_CURRENT_READ).fetchone()
            archive=state_records.execute(db, runtime_sql.Query.SELECT_CITY_RESIDENT_MIGRATIONS_IS_ADOPTED, (current['generation'],)).fetchone()
        marker=(json.loads(record[0]).get('residentSuperseded') or {}) if record else {}
        return bool(archive and marker.get('sourceDigest')==archive[0] and marker.get('generation')==current['generation'])

    def manages(self, generation):
        with self.store.connect() as db:
            return state_records.execute(db, runtime_sql.Query.SELECT_CITY_RESIDENT_NATIVE_MANAGES, (generation,)).fetchone() is not None

    def _save(self, record):
        with self.store.connect() as db:
            state_records.execute(db, runtime_sql.Query.UPDATE_CITY_RESIDENT_NATIVE_SAVE, (record['phase'], json.dumps(record, sort_keys=True), record['owner'], record['generation']))

    @staticmethod
    def _fresh(evidence, generation):
        now = time.time()
        if evidence.get('generation') != generation or not is_fresh(seconds(evidence.get('observedAt')), now, EVIDENCE_WINDOW):
            raise EvidenceUnavailable('Resident mutation requires fresh generation evidence')
        for name in ('ue', 'amf', 'smf', 'upf'):
            row = evidence.get('sources', {}).get(name, {})
            if row.get('available') is not True or not age_fresh(now-seconds(row.get('observedAt')), UE_UPF_WINDOW if name in {'ue','upf'} else EVIDENCE_WINDOW):
                raise EvidenceUnavailable('Resident mutation requires fresh native sources')

    @staticmethod
    def _reusable_observation(record, status, pods, generation, prior_binding):
        """Require the same live UE, PDU, serving cell and requested UPF path."""
        if not isinstance(prior_binding, dict):
            return False
        identity_fields = ('sessionKey', 'upf', 'nativeUpfId', 'upfEpoch',
                           'podUid', 'containerId', 'processEpoch')
        if any(not isinstance(prior_binding.get(key), str) or not prior_binding[key]
               for key in identity_fields):
            return False
        if (not isinstance(status, dict) or not isinstance(status.get('devices'), list)
                or not isinstance(status.get('perSession'), list) or not isinstance(pods, list)):
            return False
        now = time.time()
        try:
            fresh = (status.get('schemaVersion') == 'cityverse.current-state/v2'
                and status.get('generation') == generation
                and status.get('status') == 'established' and not status.get('errors')
                and is_fresh(seconds(status.get('observedAt')), now, EVIDENCE_WINDOW))
        except (ValueError, TypeError, OverflowError):
            return False
        if not fresh:
            return False
        device_id = record['device']['device_id']
        devices = [r for r in status.get('devices', ()) if r.get('deviceId') == device_id]
        sessions = [r for r in status.get('perSession', ()) if r.get('deviceId') == device_id]
        owned = [p for p in pods if p.get('metadata', {}).get('name') ==
                 f"cv-ue-g{generation}-{record['podIndex']}"]
        if len(devices) != 1 or len(sessions) != 1 or len(owned) != 1:
            return False
        device, session, pod = devices[0], sessions[0], owned[0]
        proof = session.get('proof')
        if not isinstance(proof, dict) or not isinstance(proof.get('spatialRan'), dict):
            return False
        spatial = proof['spatialRan']
        access = record['spatialAccess']
        try:
            native_fresh = all(is_fresh(seconds(value), now, EVIDENCE_WINDOW) for value in
                (proof['observedAt'], spatial['observedAt']))
        except (KeyError, ValueError, TypeError, OverflowError):
            return False
        return bool(native_fresh and device.get('supi') == record['supi']
            and device.get('registered') is True and device.get('pduEstablished') is True
            and device.get('podUid') == pod.get('metadata', {}).get('uid')
            and not pod.get('metadata', {}).get('deletionTimestamp')
            and device.get('containerId') and device.get('processEpoch')
            and isinstance(device.get('sessionKeys'), list)
            and len(device['sessionKeys']) == 1
            and session.get('sessionKey') in device['sessionKeys']
            and session.get('podUid') == device['podUid']
            and session.get('containerId') == device['containerId']
            and session.get('processEpoch') == device['processEpoch']
            and all(session.get(key) == prior_binding[key] for key in identity_fields)
            and session.get('supi') == record['supi']
            and session.get('servingCellId') == record['servingCellId']
            and session.get('sourceLocation') == record['sourceLocation']
            and spatial.get('gnbId') == access.get('gnbId')
            and spatial.get('gnbPodUid') == access.get('gnbPodUid')
            and spatial.get('pdr_far_gnb_verified') is True
            and session.get('upf') and session.get('nativeUpfId') and session.get('upfEpoch')
            and (record.get('targetUpfId') is None
                 or session.get('upf') == record['targetUpfId']))

    def _records(self, reservation, body, resolution, current):
        from backend.onprem.runtime.ue.devices import current_device_launch_contract
        from backend.onprem.domain.intents.device_contracts import DeviceAllocation
        from backend.onprem.domain.scenarios.demand import EVENT_SLICES
        contract = current_device_launch_contract(self.controller.driver)
        catalog = dict(contract.device_sessions)
        pdu_ids = {(g, logical): pdu for g, logical, pdu in contract.device_session_ids}
        groups = {r['groupId']: r for r in body['demandGroups']}
        accesses = {r['groupId']: r for r in resolution['resolvedGroups']}
        if set(groups) != set(accesses):
            raise EvidenceConflict('Resident spatial group coverage changed')
        original = {r['device']['device_id']: r for r in current['allocation'] if 'device' in r}
        if len(original) != len(current['allocation']):
            raise EvidenceIntegrityFault('Resident fleet cannot silently adopt legacy shard identities')
        used_indexes = {r.get('podIndex', i) for i,r in enumerate(current['allocation'])}
        next_index = max(used_indexes, default=-1)+1
        result, modes = [], {}
        for member in reservation['allocations']:
            try:
                slot=int(member['supi'].removeprefix('imsi-'))-BASE_IMSI
            except (ValueError,TypeError,AttributeError):
                raise EvidenceConflict('Resident subscription is outside commissioned native pool') from None
            if not 0 <= slot < 1000 or member['credentialGroup'] != slot//250:
                raise EvidenceConflict('Resident subscription credential slot changed')
            if any(r['supi']==member['supi'] and r['device']['device_id']!=member['deviceId'] for r in current['allocation']):
                raise EvidenceConflict('Resident subscription already belongs to another device identity')
            group = groups.get(member['groupId'])
            if group is None:
                raise EvidenceConflict('Resident allocation group changed')
            name = 'embb' if group['profileId'] == 'web_browsing' else EVENT_SLICES[group['profileId']]
            device = DeviceAllocation(member['deviceId'], member['supi'], member['credentialGroup'], name,
                                      member['networkScope'], catalog[name])
            old = original.get(device.device_id)
            if old and (old['supi'] != device.supi or old['credentialGroup'] != device.credential_group
                        or old['device']['network_scope'] != device.network_scope):
                raise EvidenceConflict('Resident immutable subscription identity changed')
            index = old.get('podIndex', current['allocation'].index(old)) if old else next_index
            if old is None:
                next_index += 1
            record = {'supi': device.supi, 'slice': name, 'credentialGroup': device.credential_group,
                'device': device.to_dict(), 'podIndex': index,
                'runtimePolicyDigest': self.controller.driver.runtime_policy_digest,
                'spatialAccess': deepcopy(accesses[member['groupId']]),
                'sourceLocation': deepcopy(member['sourceLocation']), 'demandGroupId': member['groupId'],
                'servingCellId': accesses[member['groupId']]['cellId'], 'demandProfile': group['profileId'],
                'scenario': group['profileId'], 'serviceId': group.get('serviceId'),
                'targetUpfId': accesses[member['groupId']].get('upfId')}
            # A new geographic preference is demand, not permission to replace
            # a live connection. Reuse still requires the exact subscription,
            # slice/DNN/session launch contract and current native proof below.
            compatibility_fields = ('device', 'slice', 'credentialGroup', 'runtimePolicyDigest',
                                    'serviceId', 'demandProfile')
            compatible = old is not None and json.dumps({k: old.get(k) for k in compatibility_fields},
                sort_keys=True) == json.dumps({k: record.get(k) for k in compatibility_fields}, sort_keys=True)
            if compatible:
                record = {**deepcopy(old), **record}
                record['requestedSourceLocation'] = deepcopy(member['sourceLocation'])
                for key in ('sourceLocation', 'servingCellId', 'targetUpfId'):
                    record[key] = deepcopy(old.get(key))
                record['spatialAccess'] = deepcopy(old['spatialAccess'])
                record['spatialAccess']['groupId'] = member['groupId']
            else:
                record.update(deviceBirthId=str(uuid4()), deviceBornAt=time.time(),
                    reservedSessions=[{'supi':device.supi, 'pdu_session_id':pdu_ids[(name,s.session_id)],
                        'slice':name, 'credential_group':device.credential_group, 'nonce':uuid4().hex,
                        'session_id':s.session_id} for s in device.sessions])
            result.append(record)
            modes[device.device_id] = 'reuse' if compatible else 'reconnect' if old else 'connect'
        for group_id, group in groups.items():
            if sum(r['demandGroupId'] == group_id for r in result) != group['ueCount']:
                raise EvidenceConflict('Resident allocation count changed')
        if len(original.keys() | {r['device']['device_id'] for r in result}) > 100:
            raise EvidenceConflict('Resident native fleet exceeds commissioned 100-device bound')
        return result, modes

    def preview_modes(self, reservation, body, spatial_resolution):
        """Read-only candidate classification; no claim of actual attachment."""
        current=self.store.current()
        if current is None:
            raise EvidenceUnavailable('Native generation initialization required')
        records,modes=self._records(reservation,body,spatial_resolution,current)
        status=self.controller.status()
        pods=self.controller.driver.read_pods()
        if isinstance(pods,dict):pods=pods.get('items',[])
        previous=self._latest_released_bindings(current['generation'])
        for record in records:
            device_id=record['device']['device_id']
            if modes[device_id]!='reuse':continue
            if not self._reusable_observation(record,status,pods,current['generation'],previous.get(device_id)):
                modes[device_id]='needs_verification'
        return modes

    async def prepare(self, owner, reservation, body, spatial_resolution, *, maximum_interruption_seconds=None):
        controller = self.controller
        if maximum_interruption_seconds is not None:
            raise EvidenceConflict('session.rebuild_not_authorized')
        async with controller._lock:
            controller._assert_startup_not_quarantined()
            self.store.assert_no_active_exceptional()
            if reservation.get('owner') != owner or reservation.get('status') != 'reserved':
                raise EvidenceConflict('Exact active resident allocation required')
            request_parts = [reservation['allocations'], body, spatial_resolution]
            request = json.dumps(request_parts, sort_keys=True)
            with self.store.connect() as db:
                previous = state_records.execute(db, runtime_sql.Query.SELECT_CITY_RESIDENT_NATIVE_PREPARE, (owner,)).fetchone()
            if previous:
                if previous[0] != request:
                    raise EvidenceConflict('Resident native owner request changed')
                record = json.loads(previous[1])
                if record['phase'] == 'released':
                    raise EvidenceConflict('Released resident native owner cannot restart')
                if 'reconnect' in record.get('reuseModes', {}).values():
                    raise EvidenceConflict('session.rebuild_not_authorized: historical operation requires reconciliation')
                return self._receipt(record)
            current = self.store.current()
            if current is None:
                raise EvidenceUnavailable('Explicit native empty-generation initialization required before residents')
            # Existing dynamic fleet deltas have their own immutable birth
            # journal. They cannot be silently rewritten as resident resources.
            if current.get('populationRevision',0):
                with self.store.connect() as db:
                    legacy=state_records.execute(db, runtime_sql.Query.SELECT_UE_POPULATION_CURRENT_READ).fetchone()
                    archive=state_records.execute(db, runtime_sql.Query.SELECT_CITY_RESIDENT_MIGRATIONS_IS_ADOPTED, (current['generation'],)).fetchone()
                marker=(json.loads(legacy[0]).get('residentSuperseded') or {}) if legacy else {}
                if not archive or marker.get('sourceDigest')!=archive[0]:
                    raise EvidenceIntegrityFault('Dynamic population journal requires explicit resident migration')
            if any(r['phase'] not in {'installed','released'} for r in self._plans(current['generation'])):
                raise EvidenceUnavailable('Another resident reconnect is pending')
            records, modes = self._records(reservation, body, spatial_resolution, current)
            if 'reconnect' in modes.values():
                raise EvidenceConflict('session.transition_unsupported: existing connection is incompatible')
            # Verify existing Pod/PDU ownership before any journal write. Missing
            # evidence blocks admission; it never grants reconnect permission.
            pods = await asyncio.to_thread(controller.driver.read_pods)
            if isinstance(pods, dict):
                pods = pods.get('items', [])
            actual_status = controller.status()
            previous_bindings = self._latest_released_bindings(current['generation'])
            for row in records:
                device_id = row['device']['device_id']
                if modes[device_id] != 'reuse':
                    continue
                if not self._reusable_observation(row,actual_status,pods,current['generation'],
                                                  previous_bindings.get(device_id)):
                    raise EvidenceUnavailable('session.reuse_evidence_unavailable: reconcile before retry')
            record = {'owner':owner, 'generation':current['generation'], 'phase':'installing',
                'records':records, 'reuseModes':modes, 'oldPods':{}, 'signals':{}, 'created':time.time(),
                'oldAllocation':current['allocation'], 'oldDesired':current['desired'],
                'changedSupis':[], 'allowSessionRebuild': False}
            with self.store.connect() as db:
                state_records.execute(db, runtime_sql.Query.BEGIN_TRANSACTION_TRANSACTION)
                self.store._assert_recovery_clear(db, require_fresh=True)
                actual = state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_ADOPT_CURRENT).fetchone()
                if actual[0] != current['generation'] or json.loads(actual[1]) != current['allocation']:
                    raise EvidenceConflict('Resident native generation changed before reservation')
                state_records.execute(db, runtime_sql.Query.INSERT_CITY_RESIDENT_NATIVE_PREPARE, (owner,current['generation'],request,record['phase'],json.dumps(record, sort_keys=True)))
                state_records.execute(db, runtime_sql.Query.UPDATE_GENERATIONS_STOP, (json.dumps(blank_status(current['generation'],current['desired'])),current['generation']))
            controller.verifier.reset()
            return self._receipt(record)

    @staticmethod
    def _receipt(record):
        return {'generation':record['generation'], 'deviceIds':[r['device']['device_id'] for r in record['records']],
                'reuseModes':record['reuseModes'], 'phase':record['phase']}

    def advance(self, current):
        """Called under UEController's existing writer fence, one bounded step."""
        plans = [r for r in self._plans(current['generation']) if r['phase'] not in {'installed','released'}]
        if not plans:
            return False
        if len(plans) != 1:
            raise EvidenceIntegrityFault('Multiple pending resident reconnect journals')
        plan = plans[0]
        if plan.get('phase') == 'retiring' or 'reconnect' in plan.get('reuseModes', {}).values():
            # Historical journals stay intact for diagnostics/readback; loading
            # one must not revive retired signal/delete/rebuild authority.
            raise EvidenceConflict('session.rebuild_not_authorized: historical operation requires reconciliation')
        if plan['phase']=='installing':
            targets={r['device']['device_id']:r for r in plan['records']}
            remaining=[r for r in plan['oldAllocation'] if r['device']['device_id'] not in targets]
            allocation=remaining+plan['records']
            counts={name:sum(r['slice']==name for r in allocation) for name in SLICES}
            with self.store.connect() as db:
                state_records.execute(db, runtime_sql.Query.BEGIN_TRANSACTION_TRANSACTION)
                self.store._assert_recovery_clear(db)
                row=state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_ADOPT_CURRENT).fetchone()
                if row[0]!=current['generation'] or json.loads(row[1]) not in (plan['oldAllocation'],allocation):
                    raise EvidenceConflict('Resident generation ownership changed during reconnect')
                result=blank_status(current['generation'],counts)
                old_population=state_records.execute(db, runtime_sql.Query.SELECT_UE_POPULATION_CURRENT_READ).fetchone()
                if old_population:
                    legacy=json.loads(old_population[0])
                    if legacy.get('generation')==current['generation'] and legacy.get('residentSuperseded'):
                        if json.loads(row[1])!=allocation:
                            legacy['revision']+=1
                            state_records.execute(db, runtime_sql.Query.UPDATE_UE_POPULATION_CURRENT_ADOPT_CURRENT, (json.dumps(legacy,sort_keys=True),))
                        result['populationRevision']=legacy['revision']
                state_records.execute(db, runtime_sql.Query.UPDATE_GENERATIONS_ADVANCE, (json.dumps(counts),json.dumps(allocation),json.dumps(result),current['generation']))
                plan['phase']='installed'
                state_records.execute(db, runtime_sql.Query.UPDATE_CITY_RESIDENT_NATIVE_ADVANCE, (plan['phase'],json.dumps(plan,sort_keys=True),plan['owner']))
            self.controller.verifier.reset()
            # Next regular reconciliation launches only missing Pods using the
            # existing per-Pod namespace/subscriber/gNB/mutation admission gates.
            return True
        return True

    @staticmethod
    def _absent(evidence, supis, after):
        if not isinstance(evidence.get('ues'),list):
            raise EvidenceUnavailable('Complete native residual census required for reconnect')
        if not all(seconds(evidence['sources'][s]['observedAt']) > after for s in ('amf','smf','upf')):
            return False
        for row in evidence.get('ues',[]):
            if str(row.get('supi','')).startswith('residual-upf-'):
                return False
            if row.get('supi') in supis and (row.get('amf',{}).get('registered') is True
                    or row.get('smf',{}).get('sessionCount',0)>0 or row.get('upf',{}).get('pfcpSeid')):
                return False
        for row in evidence.get('gnb',{}).values():
            if set(row.get('supis',())) & set(supis):
                return False
        return True

    def project(self, reservation, status):
        from backend.onprem.domain.evidence.sessions import session_rows
        selected={r['deviceId'] for r in reservation['allocations']}
        value=deepcopy(status)
        if value.get('schemaVersion')!='cityverse.current-state/v2':
            return value  # Pending/unavailable remains unavailable, never invented V2.
        rows=session_rows(value)
        value['devices']=[r for r in value['devices'] if r['deviceId'] in selected]
        value['perUe']=deepcopy(value['devices'])
        value['perSession']=[r for r in rows if r['deviceId'] in selected]
        if {r['deviceId'] for r in value['devices']} != selected:
            value.update(status='verification_unavailable',errors=['Resident selected native cohort incomplete'])
        value['requested']=len(selected)
        for key in ('allocated','registered','pduEstablished','trafficVerified'):
            value[key]=sum(r.get(key) is True if key!='allocated' else True for r in value['devices'])
        value['requestedSessions']=sum(len(r['sessionKeys']) for r in value['devices'])
        value['establishedSessions']=len(value['perSession'])
        for name,counts in value['slices'].items():
            members=[r for r in value['devices'] if r['slice']==name]
            counts['requested']=len(members)
            for key in ('allocated','registered','pduEstablished','trafficVerified'):
                counts[key]=sum(r.get(key) is True if key!='allocated' else True for r in members)
        session_rows(value)
        return value

    def continuity_proof(self, owner, generation, status):
        """Bound each reconnect by its own native stop and new PDU readback."""
        plans = [p for p in self._plans(generation) if p.get('owner') == owner]
        if len(plans) != 1 or plans[0].get('phase') != 'installed':
            raise EvidenceIntegrityFault('Exact installed resident continuity journal required')
        plan = plans[0]
        budget = plan.get('maximumInterruptionSeconds')
        retain_only = plan.get('allowSessionRebuild') is False
        if retain_only and budget is not None:
            raise EvidenceConflict('Resident continuity policy changed')
        if budget is None and not retain_only:
            return None  # Historical resident rounds did not have a continuity policy.
        if not retain_only and (type(budget) is not int or not 0 < budget <= 300):
            raise EvidenceConflict('Resident continuity policy changed')
        if (not isinstance(plan.get('records'), list)
                or not isinstance(plan.get('reuseModes'), dict)
                or not isinstance(plan.get('signals'), dict)
                or not isinstance(plan.get('oldPods'), dict)):
            raise EvidenceIntegrityFault('Resident continuity journal is malformed')
        sessions = status.get('perSession') if isinstance(status, dict) else None
        if not isinstance(sessions, list) or any(not isinstance(row, dict) for row in sessions):
            raise EvidenceUnavailable('Native PDU census required for continuity proof')
        previous = self._latest_released_bindings(generation)
        evidence, reused = [], []
        for record in plan['records']:
            device_id = record['device']['device_id']
            matched = [row for row in sessions if row.get('deviceId') == device_id]
            if plan['reuseModes'].get(device_id) == 'connect':
                # A first resident birth has no previous native session to
                # interrupt.  The current V2 connectivity gate proves its new
                # PDU; the continuity journal must prove that this was not a
                # silently replaced resident or an unverified reconnect.
                old_allocation = plan.get('oldAllocation')
                if (not isinstance(old_allocation, list)
                        or any(isinstance(row, dict)
                               and row.get('device', {}).get('device_id') == device_id
                               for row in old_allocation)
                        or device_id in plan['oldPods']
                        or device_id in plan['signals']
                        or previous.get(device_id) is not None
                        or len(matched) != 1
                        or matched[0].get('supi') != record['supi']
                        or any(not matched[0].get(field) for field in
                               ('sessionKey', 'podUid', 'containerId', 'processEpoch',
                                'upf', 'nativeUpfId', 'upfEpoch'))
                        or not isinstance(matched[0].get('proof'), dict)
                        or not matched[0]['proof'].get('observedAt')):
                    raise EvidenceUnavailable('Resident initial PDU birth is unproven')
                continue
            if plan['reuseModes'].get(device_id) == 'reuse':
                prior = previous.get(device_id)
                fields = ('sessionKey', 'upf', 'nativeUpfId', 'upfEpoch',
                          'podUid', 'containerId', 'processEpoch')
                if (len(matched) != 1 or not isinstance(prior, dict)
                        or any(not prior.get(field) or matched[0].get(field) != prior[field]
                               for field in fields)):
                    raise EvidenceConflict('Resident reused PDU lineage changed')
                reused.append(device_id)
                continue
            if plan['reuseModes'].get(device_id) != 'reconnect':
                raise EvidenceIntegrityFault('Resident continuity mode is invalid')
            if retain_only:
                raise EvidenceConflict('session.rebuild_not_authorized')
            signal = plan['signals'].get(device_id)
            old_pod = plan['oldPods'].get(device_id)
            if (not isinstance(signal, dict) or signal.get('alreadyTerminated')
                    or not isinstance(old_pod, dict) or len(matched) != 1):
                raise EvidenceUnavailable('Reconnect interruption origin or new PDU is unproven')
            session = matched[0]
            try:
                if type(signal['reservedAt']) not in (int, float):
                    raise ValueError('native stop timestamp must be numeric')
                started = float(signal['reservedAt'])
                observed = seconds(session['proof']['observedAt'])
                duration = observed - started
            except (KeyError, TypeError, ValueError, OverflowError):
                raise EvidenceUnavailable('Reconnect native timing proof is incomplete') from None
            old_pod_uid = old_pod.get('metadata', {}).get('uid')
            if (not old_pod_uid or session.get('supi') != record['supi']
                    or session.get('podUid') == old_pod_uid
                    or not 0 <= duration <= budget):
                raise EvidenceConflict('session.interruption_budget_exhausted')
            evidence.append({'deviceId': device_id, 'startedAt': signal['reservedAt'],
                'pduObservedAt': session['proof']['observedAt'], 'interruptionSeconds': duration})
        return {'maximumInterruptionSeconds': budget, 'reusedDeviceIds': reused,
                'reconnections': evidence}

    async def release(self, owner, reservation, snapshot, *, evidence=None, ownership_guard=None):
        """installed -> released only after scoped cleanup, not fleet readiness.

        This releases the scenario's resident lease while preserving every UE.
        Missing/expired absence proof waits in quarantine; owner/generation or
        allocation changes reject release. There is no connectivity prerequisite:
        transient registration/ICMP observation cannot strand a restored lease.
        A durable journal CAS is the terminal transition; a failed CAS releases
        nothing. The caller separately commits population/round completion.
        """
        from backend.onprem.domain.evidence.ue import ResidentReleaseEvidence
        from backend.onprem.core.errors import ResidentReleaseConflict
        if reservation.get('owner')!=owner:
            raise ResidentReleaseConflict('Resident release owner changed')
        if type(evidence) is not ResidentReleaseEvidence or not callable(ownership_guard):
            raise EvidenceConflict('Exact resident cleanup authority required')
        async with self.controller._lock:
            ownership_guard()
            self.store.assert_no_active_exceptional()
            with self.store.connect() as db:
                row=state_records.execute(db, runtime_sql.Query.SELECT_CITY_RESIDENT_NATIVE_RELEASE, (owner,)).fetchone()
            if row is None:
                raise EvidenceIntegrityFault('Resident native owner journal missing')
            plan=json.loads(row[0])
            if plan.get('owner') != owner:
                raise ResidentReleaseConflict('Resident cleanup owner journal changed')
            if plan['phase'] not in {'installed','released'}:
                raise EvidenceConflict('Resident reconnect uncertainty prevents lease release')
            current = self.store.current()
            if not current or plan['generation'] != current['generation']:
                raise ResidentReleaseConflict('Resident cleanup generation changed')
            if not evidence.permits(snapshot, current, time.time()):
                raise EvidenceUnavailable('Fresh resident cleanup scope required for release')
            expected={r['deviceId']:r for r in reservation['allocations']}
            planned={r['device']['device_id']:r for r in plan['records']}
            allocated={r['device']['device_id']:r for r in current['allocation']}
            if (not expected or len(expected) != len(reservation['allocations'])
                    or len(planned) != len(plan['records']) or set(expected) != set(planned)):
                raise ResidentReleaseConflict('Resident selected cleanup membership changed')
            for device_id, row in planned.items():
                if (row.get('supi') != expected[device_id]['supi']
                        or allocated.get(device_id) != row):
                    raise ResidentReleaseConflict('Resident selected native subscription changed before release')
            if any(p['phase'] not in {'installed', 'released'} for p in self._plans(current['generation'])):
                raise EvidenceConflict('Uncertain resident operation prevents lease release')
            pods = await asyncio.to_thread(self.controller.driver.read_pods)
            pods = pods.get('items', []) if isinstance(pods, dict) else pods
            observed_epochs = []
            receipt_uids = {e[0] for e in evidence.native_epochs}
            for pod in pods:
                if pod.get('metadata', {}).get('uid') not in receipt_uids:
                    continue
                if pod['metadata'].get('deletionTimestamp'):
                    raise EvidenceConflict('Resident cleanup native epoch changed')
                for container in pod.get('status', {}).get('containerStatuses', ()):
                    if container.get('name') == 'traffic' and container.get('ready') is True:
                        observed_epochs.append((pod['metadata']['uid'], container.get('containerID'), container.get('restartCount')))
            if sorted(observed_epochs) != list(evidence.native_epochs):
                raise EvidenceConflict('Resident cleanup native epoch changed')
            original = json.dumps(plan, sort_keys=True)
            if plan['phase'] == 'installed':
                plan['lastBindings'] = self._published_bindings(snapshot, planned)
                plan['releasedAt'] = time.time()
            plan['phase'] = 'released'
            with self.store.connect() as db:
                state_records.execute(db, runtime_sql.Query.BEGIN_TRANSACTION_TRANSACTION)
                self.store._assert_recovery_clear(db)
                ownership_guard()
                actual = state_records.execute(db, runtime_sql.Query.SELECT_GENERATIONS_ADOPT_CURRENT).fetchone()
                if (not actual or actual[0] != current['generation']
                        or json.loads(actual[1]) != current['allocation']
                        or not evidence.permits(snapshot, current, time.time())):
                    raise ResidentReleaseConflict('Resident cleanup scope changed before release')
                changed = state_records.execute(db, runtime_sql.Query.UPDATE_CITY_RESIDENT_NATIVE_RELEASE, ('released', json.dumps(plan, sort_keys=True), owner, current['generation'], original))
                if changed.rowcount != 1:
                    raise ResidentReleaseConflict('Resident cleanup owner journal changed before release')
            evidence.consume()
            return {'ueLeaseReleased':True,'fleetPreserved':True,'uesReleased':False,'podsAbsent':False,
                'verifiedDeviceIds':sorted(expected), 'generation':plan['generation'],
                'observedAt':timestamp(evidence.observed_at),'scope':'round-resources-only'}
