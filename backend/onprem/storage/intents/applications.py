"""Persist native execution claims and transition receipts for intent operations."""
from __future__ import annotations
import json
import time
from backend.onprem.domain.intents.contracts import compact_json_digest
from backend.onprem.domain.intents.action_contracts import ServiceRouteBinding, _json, _text
import os
from pathlib import Path

from backend.onprem.core.errors import ActuationBlocked
from backend.onprem.storage.core.connection import Journal, open_db
from backend.onprem.domain.intents.contracts import compact_json_digest as digest
from backend.onprem.storage.core.codec import dumps


def _observation_census(path, tables):
    """Read every required journal table without creating or claiming anything.

    mode=ro can use SQLite WAL coordination sidecars; it does not mutate
    authority rows. Missing schemas are unknown, never an empty registry.
    """
    path = Path(path)
    if not path.is_absolute() or path.is_symlink() or not path.is_file():
        raise ActuationBlocked('Application census journal unavailable')
    with open_db(path, mode='ro', timeout=1, snapshot=True) as db:
        result = {}
        for table in tables:  # Closed, code-owned names, never HTTP input.
            rows = db.execute('SELECT * FROM ' + table + ' ORDER BY id').fetchall()
            result[table] = [list(row) for row in rows]
        result['revision'] = digest(result)
        return result


def command_key(target, action, authority, parameters):
    identity = [target, action, authority['owner_id'], authority['operation_id']]
    if action == 'restore':
        identity.append(parameters['before_version'])
    return digest(identity)


class ApplicationCommandJournal(Journal):
    def capacity_census(self, *, deadline_at):
        from backend.onprem.storage.city.allocation_base import capacity_journal_census
        return capacity_journal_census(self.path, source='application-journal',
            required_tables={'applications': ('id', 'value'),
                             'application_commands': ('id', 'fingerprint', 'value'),
                             'scenario_applications': ('id', 'value')}, deadline_at=deadline_at)

    def observation_census(self):
        return _observation_census(self.path, ('applications', 'application_commands', 'scenario_applications'))

    def __init__(self, path, *, initialize=True):
        super().__init__(path, timeout=10, create=True, fenced=True)
        if not self.path.is_absolute() or self.path.is_symlink():
            raise ValueError('Private absolute application journal required')
        if not initialize:
            if not self.path.is_file():
                raise ValueError('Existing application journal required for observation')
            return
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        descriptor = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o600)
        os.close(descriptor)
        if os.name != 'nt' and self.path.stat().st_mode & 0o077:
            raise ValueError('Private application journal permissions required')
        with self.connect() as db:
            db.executescript('CREATE TABLE IF NOT EXISTS applications (id TEXT PRIMARY KEY,value TEXT NOT NULL);'
                'CREATE TABLE IF NOT EXISTS application_commands (id TEXT PRIMARY KEY,fingerprint TEXT NOT NULL,value TEXT NOT NULL);'
                'CREATE TABLE IF NOT EXISTS scenario_applications (id TEXT PRIMARY KEY,value TEXT NOT NULL);'
                'CREATE TABLE IF NOT EXISTS scenario_application_runs (id TEXT PRIMARY KEY,value TEXT NOT NULL);')

    def scenario_instances(self, run_id=None):
        with self.connect() as db:
            rows = [json.loads(r[0]) for r in db.execute('SELECT value FROM scenario_applications ORDER BY id')]
        return [r for r in rows if run_id is None or r['scenarioRunId'] == run_id]

    def claim_scenario_instance(self, value):
        """One permanent run/demand identity and one live address-slot owner."""
        with self.write() as db:
            old = db.execute('SELECT value FROM scenario_applications WHERE id=?', (value['instanceId'],)).fetchone()
            if old:
                old = json.loads(old[0])
                if old['request'] != value['request']:
                    raise ActuationBlocked('Scenario application replay differs')
                return old, False
            run = db.execute('SELECT value FROM scenario_application_runs WHERE id=?', (value['scenarioRunId'],)).fetchone()
            if run and json.loads(run[0]).get('stop'):
                raise ActuationBlocked('Scenario application admission is stopped')
            for raw, in db.execute('SELECT value FROM scenario_applications'):
                other = json.loads(raw)
                if other['slotId'] == value['slotId'] and other['state'] != 'removed':
                    raise ActuationBlocked('Scenario application slot is occupied')
            db.execute('INSERT INTO scenario_applications VALUES (?,?)', (value['instanceId'], _json(value)))
            return value, True

    def update_scenario_instance(self, instance_id, **changes):
        with self.write() as db:
            raw = db.execute('SELECT value FROM scenario_applications WHERE id=?', (instance_id,)).fetchone()
            if raw is None:
                raise ActuationBlocked('Scenario application ownership missing')
            value = json.loads(raw[0])
            if set(changes) & {'request', 'scenarioRunId', 'demandId', 'instanceId', 'slotId', 'slot'}:
                raise ValueError('Immutable scenario application identity')
            value.update(changes)
            db.execute('UPDATE scenario_applications SET value=? WHERE id=?', (_json(value), instance_id))
        return value

    def scenario_run(self, run_id):
        with self.connect() as db:
            row = db.execute('SELECT value FROM scenario_application_runs WHERE id=?', (run_id,)).fetchone()
        return json.loads(row[0]) if row else {'scenarioRunId': run_id}

    def record_scenario_stage(self, run_id, stage, receipt):
        """Immutable stage receipts: crash recovery reads, never resends a stop."""
        with self.write() as db:
            row = db.execute('SELECT value FROM scenario_application_runs WHERE id=?', (run_id,)).fetchone()
            value = json.loads(row[0]) if row else {'scenarioRunId': run_id}
            if stage in value and value[stage] != receipt:
                raise ActuationBlocked('Scenario application stage replay differs')
            value[stage] = receipt
            db.execute('INSERT OR REPLACE INTO scenario_application_runs VALUES (?,?)', (run_id, _json(value)))
        return value

    def connect(self):
        return self.write(begin=None)

    def target(self, target, db=None):
        if db is None:
            with self.connect() as connection:
                return self.target(target, connection)
        row = db.execute('SELECT value FROM applications WHERE id=?', (target,)).fetchone()
        return json.loads(row[0]) if row else {'revision': 0, 'owner_id': None, 'operation_id': None, 'resources': [], 'busy': None}

    def save(self, target, record, db):
        db.execute('INSERT OR REPLACE INTO applications VALUES (?,?)', (target, dumps(record, sort=False, compact=False)))

    def claim(self, target, action, authority, parameters, before):
        key = command_key(target, action, authority, parameters)
        fingerprint = digest({'authority': authority, 'parameters': parameters})
        with self.write() as db:
            old = db.execute('SELECT fingerprint,value FROM application_commands WHERE id=?', (key,)).fetchone()
            if old:
                if old[0] != fingerprint:
                    raise ActuationBlocked('Application command replay differs')
                return key, json.loads(old[1]), False
            record = self.target(target, db)
            if (record['busy'] or record['owner_id'] not in (None, authority['owner_id'])
                    or record['revision'] != before.get('journal_revision')):
                raise ActuationBlocked('Application command or another owner holds target')
            command = dict(target_id=target, action=action, authority=authority, parameters=parameters,
                           before=before, phase='prepared', resources=[], result=None)
            record.update(busy=key, owner_id=authority['owner_id'], operation_id=authority['operation_id'], revision=record['revision'] + 1)
            self.save(target, record, db)
            db.execute('INSERT INTO application_commands VALUES (?,?,?)', (key, fingerprint, dumps(command, sort=False, compact=False, strict=False)))
        return key, command, True

    def advance(self, key, phase, *, resources=None, result=None, finish=False):
        with self.write() as db:
            row = db.execute('SELECT value FROM application_commands WHERE id=?', (key,)).fetchone()
            command = json.loads(row[0])
            record = self.target(command['target_id'], db)
            if record['busy'] != key:
                if finish and command['phase'] == phase:
                    return command
                raise ActuationBlocked('Application command ownership changed')
            command['phase'] = phase
            if resources is not None:
                command['resources'] = resources
                record['resources'] = resources
            if result is not None:
                command['result'] = result
            record.update(revision=record['revision'] + 1, busy=None if finish else key)
            if finish and phase == 'restored':
                record.update(owner_id=command['before'].get('owner_id'), operation_id=command['before'].get('operation_id'), node_id=command['before'].get('node_id'))
            self.save(command['target_id'], record, db)
            db.execute('UPDATE application_commands SET value=? WHERE id=?', (dumps(command, sort=False, compact=False, strict=False), key))
        return command

    def commands(self):
        with self.connect() as db:
            return [(key, json.loads(value)) for key, value in db.execute('SELECT id,value FROM application_commands')]

    def reopen_unsent_deploy(self, key, authority):
        """Reclaim a restored pre-dispatch command under the admission writer fence."""
        with self.write() as db:
            raw = db.execute('SELECT value FROM application_commands WHERE id=?', (key,)).fetchone()
            if raw is None:
                raise ActuationBlocked('Unsent application command disappeared')
            command = json.loads(raw[0])
            target = command['target_id']
            record = self.target(target, db)
            if (command['action'] != 'deploy' or command['phase'] != 'restored'
                    or command['authority'] != authority or command['resources']
                    or command['before'].get('exists') is not False
                    or record['busy'] is not None or record['owner_id'] is not None or record['resources']):
                raise ActuationBlocked('Restored application command changed')
            command['phase'] = 'prepared'
            record.update(busy=key, owner_id=authority['owner_id'], operation_id=authority['operation_id'],
                          revision=record['revision'] + 1)
            self.save(target, record, db)
            db.execute('UPDATE application_commands SET value=? WHERE id=?', (dumps(command, sort=False, compact=False, strict=False), key))

    def release_for_compensation(self, target, authority, expected_revision):
        """Transfer an uncertain own deployment to an explicit restore claim."""
        with self.write() as db:
            record = self.target(target, db)
            if (record['revision'] != expected_revision or not record['busy']
                    or record['owner_id'] != authority['owner_id'] or record['operation_id'] != authority['operation_id']):
                raise ActuationBlocked('Application recovery owner changed')
            row = db.execute('SELECT value FROM application_commands WHERE id=?', (record['busy'],)).fetchone()
            command = json.loads(row[0])
            if command['action'] != 'deploy' or command['phase'] != 'recovery_required':
                raise ActuationBlocked('Only uncertain owned deployment permits compensation transfer')
            command['phase'] = 'compensation_claimed'
            db.execute('UPDATE application_commands SET value=? WHERE id=?', (dumps(command, sort=False, compact=False, strict=False), record['busy']))
            record.update(busy=None, revision=record['revision'] + 1)
            self.save(target, record, db)
            return record['revision']




class ServiceRouteJournal(Journal):
    """Atomic application fences, route bindings and exact native-flow leases."""
    def observation_census(self):
        return _observation_census(self.path, ('service_route_bindings', 'service_route_apps',
            'service_route_operations', 'service_route_flows', 'service_flow_operations',
            'service_flow_restorations', 'service_session_rebuilds'))

    def __init__(self,path, *, initialize=True):
        super().__init__(path, timeout=5, foreign_keys=True, create=True, fenced=True)
        if not initialize:
            if not self.path.is_absolute() or self.path.is_symlink() or not self.path.is_file():
                raise ValueError('Existing service route journal required for observation')
            return
        self.path.parent.mkdir(parents=True,exist_ok=True)
        with self.connect() as db:
            db.executescript('CREATE TABLE IF NOT EXISTS service_route_bindings\n                (id TEXT PRIMARY KEY, value TEXT NOT NULL);\n                CREATE TABLE IF NOT EXISTS service_route_apps\n                (id TEXT PRIMARY KEY, value TEXT NOT NULL);\n                CREATE TABLE IF NOT EXISTS service_route_operations\n                (id TEXT PRIMARY KEY, digest TEXT NOT NULL, result TEXT NOT NULL);\n                CREATE TABLE IF NOT EXISTS service_route_flows\n                (id TEXT PRIMARY KEY, binding_id TEXT NOT NULL, value TEXT NOT NULL);')

    def connect(self):
        return self.write()

    def _app(self, db, target, pod_uid):
        row = db.execute('SELECT value FROM service_route_apps WHERE id=?', (target,)).fetchone()
        value = json.loads(row[0]) if row else {'version': '0', 'accepting': True, 'pod_uid': pod_uid,
            'owner_id': None, 'operation_id': None}
        if value['pod_uid'] != pod_uid:
            if self._references(db, target):
                raise ActuationBlocked('Application Pod incarnation changed with route references')
            value = {'version': str(int(value['version']) + 1), 'accepting': True, 'pod_uid': pod_uid, 'owner_id': None, 'operation_id': None}
            db.execute('INSERT OR REPLACE INTO service_route_apps VALUES (?,?)', (target, _json(value)))
        return value


    def _references(self, db, target):
        bindings = [json.loads(row[0]) for row in db.execute('SELECT value FROM service_route_bindings')]
        routes = sum(b['application_instance_id'] == target and b['accepting'] for b in bindings)
        flows = sum(json.loads(row[0])['application_instance_id'] == target for row in db.execute('SELECT value FROM service_route_flows'))
        return routes + flows


    def read(self, binding_id):
        with self.connect() as db:
            row = db.execute('SELECT value FROM service_route_bindings WHERE id=?', (binding_id,)).fetchone()
        return None if row is None else json.loads(row[0])


    def drain(self, binding_id, owner_id, operation_id, expected_version):
        with self.connect() as db:
            row = db.execute('SELECT value FROM service_route_bindings WHERE id=?', (binding_id,)).fetchone()
            if not row:
                raise ActuationBlocked('Owned application route is missing')
            value = json.loads(row[0])
            if value['owner_id'] != owner_id or value['version'] != expected_version:
                raise ActuationBlocked('Route drain owner/version changed')
            value.update(accepting=False, operation_id=operation_id, version=str(int(value['version']) + 1))
            db.execute('UPDATE service_route_bindings SET value=? WHERE id=?', (_json(value), binding_id))
            return value


    def acquire_flow(self, flow_id, route):
        """Fence every new flow; leases survive restarts and never expire by guess."""
        _text(flow_id)
        with self.connect() as db:
            row = db.execute('SELECT value FROM service_route_bindings WHERE id=?', (route['binding_id'],)).fetchone()
            if row is None or json.loads(row[0]) != {k: route.get(k, {}) if k in {'direction_ports', 'direction_containers'} else route[k]
                    for k in ServiceRouteBinding.__dataclass_fields__ if k in route or k not in {'direction_ports', 'direction_containers'}}:
                raise ActuationBlocked('Route changed before flow admission')
            app = self._app(db, route['application_instance_id'], route['application_pod_uid'])
            if not route['accepting'] or not app['accepting']:
                raise ActuationBlocked('Application route is draining')
            value = _json(route)
            old = db.execute('SELECT value FROM service_route_flows WHERE id=?', (flow_id,)).fetchone()
            if old and old[0] != value:
                raise ActuationBlocked('Flow replay changed route')
            ports = route.get('direction_ports') or {}
            if ports:
                direction = route.get('flow_direction')
                if (direction not in ports or route.get('flow_port') != ports[direction]
                        or route.get('flow_container') != route['direction_containers'][direction]):
                    raise ActuationBlocked('Exact approved directional listener lease required')
                port = ports[direction]
            else:
                port = route['port']
            # iperf3 serves one test per listener. A shared application is not a
            # per-resident listener pool; native leases survive process restarts.
            for other_id, raw in db.execute('SELECT id,value FROM service_route_flows'):
                other = json.loads(raw)
                if (other_id != flow_id and other['application_pod_uid'] == route['application_pod_uid']
                        and (other['round_id'], other['demand_group_id']) !=
                            (route['round_id'], route['demand_group_id'])):
                    raise ActuationBlocked('Application instance already has another workload')
                if (other_id != flow_id and other['application_pod_uid'] == route['application_pod_uid']
                        and other.get('flow_port', other['port']) == port):
                    raise ActuationBlocked('Commissioned application listener is already reserved')
            db.execute('INSERT OR IGNORE INTO service_route_flows VALUES (?,?,?)', (flow_id, route['binding_id'], value))
        return route


    def release_flow(self, flow_id, route):
        with self.connect() as db:
            row = db.execute('SELECT value FROM service_route_flows WHERE id=?', (flow_id,)).fetchone()
            if row and row[0] != _json(route):
                raise ActuationBlocked('Flow release route differs')
            db.execute('DELETE FROM service_route_flows WHERE id=?', (flow_id,))


    def inspect_application(self,target_id,endpoint):
        with self.connect() as db:
            value = self._app(db, target_id, endpoint.get('pod_uid'))
            return {**value, 'references': self._references(db, target_id), 'observed_at': endpoint['observed_at']}

    def set_accepting(self,target_id,accepting,owner_id,operation_id,expected_version,endpoint):
        digest = compact_json_digest([target_id, accepting, owner_id, operation_id, expected_version])
        operation_key = 'application:' + target_id + ':' + operation_id + ':' + str(accepting) + ':' + expected_version
        with self.connect() as db:
            prior = db.execute('SELECT digest,result FROM service_route_operations WHERE id=?', (operation_key,)).fetchone()
            if prior:
                if prior[0] != digest:
                    raise ActuationBlocked('Application drain operation replay differs')
                return json.loads(prior[1])
            value = self._app(db, target_id, endpoint.get('pod_uid'))
            if value['version'] != expected_version or value.get('owner_id') not in (None, owner_id):
                raise ActuationBlocked('Application endpoint fence owner/version changed')
            if accepting and value.get('operation_id') not in (None, operation_id):
                raise ActuationBlocked('Only the drain operation may reopen endpoint admission')
            value.update(accepting=accepting, owner_id=owner_id, operation_id=operation_id,
                version=str(int(value['version']) + 1))
            db.execute('INSERT OR REPLACE INTO service_route_apps VALUES (?,?)', (target_id, _json(value)))
            result = {**value, 'references': self._references(db, target_id), 'observed_at': endpoint['observed_at']}
            db.execute('INSERT INTO service_route_operations VALUES (?,?,?)', (operation_key, digest, _json(result)))
            return result

    def bind(self,request,endpoint,path):
        p=request.parameters
        if endpoint.get('scenario_run_id') is not None and endpoint['scenario_run_id'] != p['round_id']:
            raise ActuationBlocked('Scenario application cannot be shared across runs')
        operation_key = 'binding:' + request.target_id + ':' + request.operation_id
        digest = compact_json_digest(request.to_dict())
        with self.connect() as db:
            replay = db.execute('SELECT digest,result FROM service_route_operations WHERE id=?', (operation_key,)).fetchone()
            if replay:
                if replay[0] != digest:
                    raise ActuationBlocked('Route replay differs from durable operation')
                return json.loads(replay[1])
            app = self._app(db, p['application_instance_id'], endpoint['pod_uid'])
            if not app['accepting'] or app['version'] != p['expected_app_version']:
                raise ActuationBlocked('Application endpoint is draining or version changed')
            old = db.execute('SELECT value FROM service_route_bindings WHERE id=?', (request.target_id,)).fetchone()
            old = None if old is None else json.loads(old[0])
            if request.expected_version != (old['version'] if old else 'absent') or old and old['owner_id'] != request.owner_id:
                raise ActuationBlocked('Route owner/version changed')
            value = ServiceRouteBinding(binding_id=request.target_id, intent_id=request.owner_id,
                round_id=p['round_id'], generation=p['generation'], service_type=p['service_type'],
                demand_group_id=p['demand_group_id'], session_key=request.session_keys[0],
                upf_target_id=p['upf_target_id'], upf_epoch=p['upf_epoch'], application_instance_id=p['application_instance_id'],
                application_pod_uid=endpoint['pod_uid'], endpoint_id=endpoint['endpoint_id'], endpoint_revision=endpoint['endpoint_revision'],
                address=endpoint['address'], port=endpoint['port'], protocol=endpoint.get('workload_protocol', endpoint['protocol']), receiver_pod=endpoint['receiver_pod'],
                receiver_peer=path['receiver_peer'], receiver_address=endpoint['receiver_address'], owner_id=request.owner_id, operation_id=request.operation_id,
                version=str(int(old['version']) + 1) if old else '1',
                direction_ports=endpoint.get('direction_ports', {}), direction_containers=endpoint.get('direction_containers', {})).to_dict()
            # A single service/session gets one current route. Existing flow leases
            # retain their old immutable endpoint when a route is replaced.
            conflicts = [json.loads(r[0]) for r in db.execute('SELECT value FROM service_route_bindings WHERE id!=?', (request.target_id,))]
            if any(b['accepting'] and (b['round_id'], b['generation'], b['session_key'], b['service_type']) ==
                   (value['round_id'], value['generation'], value['session_key'], value['service_type']) for b in conflicts):
                raise ActuationBlocked('Ambiguous active application route')
            db.execute('INSERT OR REPLACE INTO service_route_bindings VALUES (?,?)', (request.target_id, _json(value)))
            db.execute('INSERT INTO service_route_operations VALUES (?,?,?)', (operation_key, digest, _json(value)))
            return value

    def restore_binding(self,request,before,current):
        baseline=before.get('binding')
        key='restore:'+request.target_id+':'+request.operation_id
        digest=compact_json_digest(before)
        with self.connect() as db:
            replay=db.execute('SELECT digest,result FROM service_route_operations WHERE id=?',(key,)).fetchone()
            if replay:
                if replay[0]!=digest:raise ActuationBlocked('Endpoint restoration replay differs')
                return json.loads(replay[1])
            actual=db.execute('SELECT value FROM service_route_bindings WHERE id=?',(request.target_id,)).fetchone()
            actual=json.loads(actual[0]) if actual else None
            if (actual!=current or actual['operation_id']!=request.operation_id):
                raise ActuationBlocked('Endpoint compensation owner/CAS changed')
            if db.execute('SELECT 1 FROM service_route_flows WHERE binding_id=? LIMIT 1',(request.target_id,)).fetchone():
                raise ActuationBlocked('Endpoint compensation still has active or uncertain flow references')
            value=dict(baseline if baseline is not None else current)
            value.update(version=str(int(current['version'])+1),operation_id=request.operation_id+':restore',
                accepting=baseline['accepting'] if baseline is not None else False)
            db.execute('UPDATE service_route_bindings SET value=? WHERE id=?',(_json(value),request.target_id))
            db.execute('INSERT INTO service_route_operations VALUES(?,?,?)',(key,digest,_json(value)))
        return value


    def bindings(self):
        with self.connect() as db:
            return [json.loads(row[0]) for row in db.execute('SELECT value FROM service_route_bindings')]

    def flow_operations(self):
        with self.connect() as db:
            exists=db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='service_flow_operations'").fetchone()
            return [] if not exists else [json.loads(row[0]) for row in db.execute('SELECT value FROM service_flow_operations')]

    def compensation(self,key,target_id):
        with self.connect() as db:
            record=db.execute('SELECT digest,result FROM service_route_operations WHERE id=?',(key,)).fetchone()
            refs=db.execute('SELECT 1 FROM service_route_flows WHERE binding_id=? LIMIT 1',(target_id,)).fetchone()
        return record,refs

    def binding_fence(self,target_id):
        with self.connect() as db:
            record=db.execute('SELECT value FROM service_route_bindings WHERE id=?',(target_id,)).fetchone()
            refs=db.execute('SELECT 1 FROM service_route_flows WHERE binding_id=? LIMIT 1',(target_id,)).fetchone()
        return record,refs

    def initialize_flows(self):
        with self.connect() as db:
            db.execute('CREATE TABLE IF NOT EXISTS service_flow_operations (id TEXT PRIMARY KEY,value TEXT NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS service_flow_restorations (id TEXT PRIMARY KEY,value TEXT NOT NULL)')

    def flow_operation(self,key):
        with self.connect() as db:
            row=db.execute('SELECT value FROM service_flow_operations WHERE id=?',(key,)).fetchone()
        return None if row is None else json.loads(row[0])

    def begin_flow(self,key,request):
        digest=compact_json_digest(request.to_dict())
        with self.connect() as db:
            existing=db.execute('SELECT value FROM service_flow_operations WHERE id=?',(key,)).fetchone()
            if existing:
                value=json.loads(existing[0])
                if value['request_digest']!=digest:
                    raise ActuationBlocked('Service flow operation replay differs')
                if value['state']=='complete':
                    return value,False
                raise ActuationBlocked('Native service flow outcome requires readback; automatic replay forbidden')
            value={'version':'1','request_digest':digest,'state':'dispatching','owner_id':request.owner_id,
                'operation_id':request.operation_id,'request':request.to_dict()}
            db.execute('INSERT INTO service_flow_operations VALUES (?,?)',(key,_json(value)))
        return value,True

    def complete_flow(self,key,value):
        with self.connect() as db:
            db.execute('UPDATE service_flow_operations SET value=? WHERE id=?',(_json(value),key))

    def flow_leases(self):
        with self.connect() as db:
            return [(row[0],json.loads(row[1])) for row in db.execute('SELECT id,value FROM service_route_flows')]

    def leased_routes(self):
        with self.connect() as db:
            return [json.loads(row[0]) for row in db.execute('SELECT value FROM service_route_flows')]

    def flow_lease(self,flow_id):
        with self.connect() as db:
            row=db.execute('SELECT value FROM service_route_flows WHERE id=?',(flow_id,)).fetchone()
        return None if row is None else json.loads(row[0])

    def record_flow_restoration(self,key,record):
        with self.connect() as db:
            prior=db.execute('SELECT value FROM service_flow_restorations WHERE id=?',(key,)).fetchone()
            if prior and json.loads(prior[0])!=record:
                raise ActuationBlocked('Service flow compensation replay differs')
            db.execute('INSERT OR IGNORE INTO service_flow_restorations VALUES (?,?)',(key,_json(record)))

    def flow_restoration(self,key):
        with self.connect() as db:
            row=db.execute('SELECT value FROM service_flow_restorations WHERE id=?',(key,)).fetchone()
        return None if row is None else json.loads(row[0])


class SessionRebuildJournal:
    """Exact original rebuild request; unknown child dispatch is never replayed."""
    def __init__(self,routes,*,clock=time.time):
        self.connect,self.clock=routes.connect,clock
        with self.connect() as db:
            db.execute('CREATE TABLE IF NOT EXISTS service_session_rebuilds (id TEXT PRIMARY KEY,value TEXT NOT NULL)')

    def read(self,key):
        with self.connect() as db:
            row=db.execute('SELECT value FROM service_session_rebuilds WHERE id=?',(key,)).fetchone()
        return None if row is None else json.loads(row[0])

    def save(self,key,value):
        with self.connect() as db:
            db.execute('INSERT OR REPLACE INTO service_session_rebuilds VALUES (?,?)',(key,_json(value)))

    def begin(self,key,request,before):
        digest=compact_json_digest(request.to_dict())
        with self.connect() as db:
            prior=db.execute('SELECT value FROM service_session_rebuilds WHERE id=?',(key,)).fetchone()
            if prior:
                old=json.loads(prior[0])
                if old['request_digest']!=digest:raise ActuationBlocked('Rebuild replay differs')
                if old.get('state')=='complete':return old,False
                raise ActuationBlocked('Interrupted rebuild requires child-operation readback, not redispatch')
            value={'state':'dispatching','phase':'prepared','version':before['version'],'request_digest':digest,
                'owner_id':request.owner_id,'operation_id':request.operation_id,'old_session_keys':list(request.session_keys),
                'started_at':self.clock()}
            db.execute('INSERT INTO service_session_rebuilds VALUES (?,?)',(key,_json(value)))
        return value,True

import asyncio
from copy import deepcopy
from typing import Any
from backend.onprem.domain.intents.contracts import spaced_json_digest


class ExecutionRepository:
    """Small JSON-backed store suitable for one local server process."""

    def __init__(self, path: Path, *, clock) -> None:
        self.path = path
        self.executions: dict[str, dict[str, Any]] = {}
        self._lock = asyncio.Lock()
        self._clock = clock

    async def load(self) -> None:
        if not self.path.exists():
            return
        try:
            raw = await asyncio.to_thread(self.path.read_text, encoding="utf-8")
            body = json.loads(raw)
            if isinstance(body, dict) and isinstance(body.get("executions"), dict):
                self.executions = body["executions"]
        except (OSError, ValueError, TypeError):
            # A corrupt optional cache must not prevent the local server starting.
            self.executions = {}

    async def save(self) -> None:
        async with self._lock:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            payload = json.dumps({"version": 1, "executions": self.executions}, ensure_ascii=False, indent=2)
            temporary = self.path.with_suffix(self.path.suffix + ".tmp")
            await asyncio.to_thread(temporary.write_text, payload, encoding="utf-8")
            await asyncio.to_thread(os.replace, temporary, self.path)

    async def update(self, execution_id: str, patch: dict[str, Any]) -> dict[str, Any] | None:
        record = self.executions.get(execution_id)
        if record is None:
            return None
        record.update(patch)
        record["updated_at"] = self._clock()
        await self.save()
        return record

    async def clear(self) -> list[dict[str, Any]]:
        previous = list(self.executions.values())
        self.executions.clear()
        await self.save()
        return previous


class TransitionJournal:
    def __init__(self, connect):
        self.connect = connect
        with connect() as db:
            db.executescript('CREATE TABLE IF NOT EXISTS scenario_flow_transitions\n                (id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, value TEXT NOT NULL);\n                CREATE TABLE IF NOT EXISTS scenario_flow_transition_slots\n                (scope TEXT PRIMARY KEY, transition_id TEXT NOT NULL);')

    @staticmethod
    def key(request):
        return request.operation_id + ':' + request.target_id

    def read(self, key):
        with self.connect() as db:
            row = db.execute('SELECT value FROM scenario_flow_transitions WHERE id=?', (key,)).fetchone()
        return json.loads(row[0]) if row else None

    def claim(self, request, authority, old_jobs, before):
        key = self.key(request)
        scope = spaced_json_digest([authority.binding, list(request.session_keys)])
        fingerprint = spaced_json_digest([request.to_dict(), authority.__dict__])
        with self.connect() as db:
            prior = db.execute('SELECT fingerprint,value FROM scenario_flow_transitions WHERE id=?', (key,)).fetchone()
            if prior:
                if prior[0] != fingerprint:
                    raise ActuationBlocked('Scenario transition idempotency scope changed')
                return json.loads(prior[1]), False
            owner = db.execute('SELECT transition_id FROM scenario_flow_transition_slots WHERE scope=?', (scope,)).fetchone()
            if owner:
                raise ActuationBlocked('Scenario flow already has an owned endpoint transition')
            record = dict(schema='cityverse.scenario-flow-transition/v1', transition_id=key, scope=scope,
                authority=deepcopy(authority.__dict__), request=request.to_dict(), before=deepcopy(before),
                old_jobs=deepcopy(old_jobs), new_jobs=[], old_claims={}, new_claims={}, phase='prepared',
                flow_owner='scenario', population_mutated=False, comparison_verdict='unknown',
                created_at=time.time())
            record.update(population_revision=before['population_revision'],
                old_claims={d: row['claim_path'] for d, row in before['scenario_jobs'].items()})
            db.execute('INSERT INTO scenario_flow_transitions VALUES (?,?,?)', (key, fingerprint, dumps(record, sort=False, compact=False)))
            db.execute('INSERT INTO scenario_flow_transition_slots VALUES (?,?)', (scope, key))
            return record, True

    def save(self, key, phase, **changes):
        with self.connect() as db:
            row = db.execute('SELECT value FROM scenario_flow_transitions WHERE id=?', (key,)).fetchone()
            if row is None:
                raise ActuationBlocked('Scenario transition journal missing')
            value = json.loads(row[0]); value.update(changes, phase=phase)
            # Control-phase wall times are journal provenance, never native
            # accounting-window clocks. Preserve first entry across retries.
            value.setdefault('phase_started_at', {}).setdefault(phase, time.time())
            db.execute('UPDATE scenario_flow_transitions SET value=? WHERE id=?', (dumps(value, sort=False, compact=False), key))
            if phase in {'restored','cancelled'}:
                db.execute('DELETE FROM scenario_flow_transition_slots WHERE scope=? AND transition_id=?', (value['scope'], key))
        return value

    def for_session(self, round_id, generation, session_key):
        with self.connect() as db:
            rows = db.execute('SELECT t.value FROM scenario_flow_transition_slots s JOIN scenario_flow_transitions t ON s.transition_id=t.id').fetchall()
        matches = [json.loads(row[0]) for row in rows]
        matches = [r for r in matches if r['authority']['binding']['roundId'] == round_id
            and r['authority']['binding']['generation'] == generation
            and session_key in r['request']['session_keys']]
        if len(matches) > 1:
            raise ActuationBlocked('Ambiguous scenario transition ownership')
        return matches[0] if matches else None



    def records(self):
        with self.connect() as db:
            return [json.loads(row[0]) for row in db.execute('SELECT value FROM scenario_flow_transitions')]

    def owns_slot(self,scope,transition_id):
        with self.connect() as db:
            row=db.execute('SELECT transition_id FROM scenario_flow_transition_slots WHERE scope=?',(scope,)).fetchone()
        return row is not None and row[0]==transition_id
