"""Verify native evidence of workload absence."""
import copy
import json
from backend.onprem.core.errors import RoundRuntimeBlocked


class _WorkloadAbsenceEvidenceMixin:
    def run_absence(self, snapshot, **capture_args):
        """Produce the existing run proof only for its durable nonempty roster."""
        authority = copy.deepcopy(snapshot)
        members = authority.get('ownedTrafficMembers')
        if (type(members) is not list or not members or not authority.get('roundId')
                or type(authority.get('generation')) is not int):
            raise RoundRuntimeBlocked('Durable run-owned traffic membership unavailable')
        capture_args['owned_members'] = members
        if self.resident_manager_image:
            capture_args['owned_members'] = [dict(m, runOwners=[dict(roundId=authority['roundId'],
                generation=authority['generation'])]) for m in members]
        receipt = self.capture(**capture_args)
        zero = receipt.get('nativeComplete') is True and receipt.get('registryRows') == 0 and all(type(receipt.get(k)) is int and receipt[k] == 0
            for k in ('activeJobs', 'inflightJobs', 'activeConsumers'))
        own = all(job.get('roundId') == authority['roundId'] and type(job.get('generation')) is int
                  and job['generation'] == authority['generation']
                  for row in receipt.get('nativeReceipts', []) for job in row['jobs'])
        if not zero or not own or snapshot != authority:
            raise RoundRuntimeBlocked('Run-owned job/consumer census unavailable or nonzero')
        return dict(schemaVersion='cityverse.run-traffic-absence/v1',
            source='commissioned-run-job-consumer-census', complete=True, namespace=self.namespace,
            roundId=authority['roundId'], generation=authority['generation'],
            observedAt=receipt['observedAt'], expiresAt=receipt['expiresAt'],
            evidenceRef=receipt['evidenceRef'], members=receipt['members'],
            activeJobs=0, inflightJobs=0, activeConsumers=0)

    @staticmethod
    def _lifecycle_registry_closed(receipt, servers):
        """Account for every durable row; native completeness is not closure."""
        tables = {**receipt['applicationJournalCensus'], **receipt['routeCensus']}
        retired = receipt.get('settledApplications', {})
        covered = {name:set(keys) for name,keys in retired.get('covered', {}).items()}
        active = {row['target']:row for row in servers}
        # Unresolved apps own only their application-journal rows (no route, no consumer).
        unresolved = {row['target'] for row in receipt.get('unresolvedApplications', ())}
        if len(active) != len(servers) or set(active) & set(retired.get('targets', {})):
            return False
        bindings = {key:json.loads(raw) for key,raw in tables['service_route_bindings']}
        def owned_route(value):
            row = active.get(value.get('application_instance_id'))
            return row is not None and all(value.get(k) == expected for k,expected in (
                ('owner_id',row['scenario']['scenarioRunId']),
                ('round_id',row['scenario']['scenarioRunId']),
                ('application_pod_uid',row['endpoint']['pod_uid']),
                ('demand_group_id',row['scenario']['demandId'])))
        for name, rows in tables.items():
            if name == 'revision':
                continue
            if len({r[0] for r in rows}) != len(rows):
                return False
            for entry in rows:
                key = entry[0]
                if key in covered.get(name, set()):
                    continue
                value = json.loads(entry[-1])
                row = active.get(key)
                okay = False
                if name in ('scenario_applications', 'applications') and key in unresolved:
                    okay = True
                elif name == 'application_commands' and value.get('target_id') in unresolved:
                    okay = True
                elif name == 'scenario_applications':
                    okay = row is not None and value == row['scenario'] and value['state'] == 'ready'
                elif name == 'applications' and row is not None:
                    okay = (value.get('owner_id') == row['scenario']['scenarioRunId']
                        and value.get('operation_id') == row['scenario']['request']['operationId']
                        and value.get('busy') is None and len(value.get('resources', [])) == 2
                        and {r.get('kind') for r in value['resources']} == {'Pod','Service'}
                        and all(r.get('owner_id') == value['owner_id']
                            and r.get('operation_id') == value['operation_id'] and r.get('uid')
                            for r in value['resources'])
                        and next(r['uid'] for r in value['resources'] if r['kind']=='Pod') == row['endpoint']['pod_uid'])
                elif name == 'application_commands':
                    from backend.onprem.storage.intents.applications import command_key
                    from backend.onprem.domain.intents.contracts import compact_json_digest as command_digest
                    row = active.get(value.get('target_id'))
                    okay = (row is not None and value.get('action') == 'deploy'
                        and value.get('phase') == 'deployed'
                        and value.get('authority', {}).get('owner_id') == row['scenario']['scenarioRunId']
                        and value['authority'].get('operation_id') == row['scenario']['request']['operationId']
                        and key == command_key(value['target_id'], value['action'], value['authority'], value['parameters'])
                        and entry[1] == command_digest(dict(authority=value['authority'], parameters=value['parameters'])))
                elif name == 'service_route_apps' and row is not None:
                    okay = (value.get('pod_uid') == row['endpoint']['pod_uid']
                        and value.get('owner_id') == row['scenario']['scenarioRunId']
                        and value.get('accepting') is True)
                elif name == 'service_route_bindings':
                    okay = value.get('binding_id') == key and owned_route(value)
                elif name == 'service_route_operations':
                    binding = bindings.get(value.get('binding_id'))
                    okay = (binding is not None and owned_route(value)
                        and value == binding and key == 'binding:'+value['binding_id']+':'+value['operation_id'])
                elif name == 'service_route_flows':
                    binding = bindings.get(entry[1])
                    okay = (binding is not None and owned_route(value)
                        and value.get('binding_id') == entry[1]
                        and all(value.get(k) == binding.get(k) for k in
                            ('application_instance_id','application_pod_uid','owner_id','round_id','generation','session_key')))
                # No implicit waiver for unknown tables, commands or unfinished
                # flow restoration/session rebuild obligations.
                if not okay:
                    return False
        return True

from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.core.time_codec import TEARDOWN_MAX_AGE_SECONDS
import time
import math
import re
from datetime import datetime, timezone
from backend.onprem.domain.intents.contracts import compact_json_digest as digest
from backend.onprem.runtime.scenarios.absence_evidence import _retired_lists_match
from backend.onprem.runtime.scenarios.application_workload_projection import _ApplicationWorkloadProjectionMixin


class _CurrentApplicationCapture:
    """Opaque source membership for one server-owned collector operation.

    Only a captured receipt, never a JSON record or expiry field, can be sealed.
    Its issuer supplies the existing source-closed operation check; no model
    module depends on the orchestration implementation.
    """
    def __init__(self, reader, opening, deadline, run_identity, live_check, city_scope):
        self.reader, self.opening = reader, json.dumps(opening,sort_keys=True,allow_nan=False)
        self.deadline, self.run_identity, self.live_check = deadline,run_identity,live_check
        self.city_scope=city_scope
        self.receipt_json, self.closing_check, self.minted = None,None,False

    def assert_open(self, reader, opening, deadline):
        self.live_check()
        if (reader is not self.reader or deadline != self.deadline
                or self.receipt_json is not None
                or json.dumps(opening,sort_keys=True,allow_nan=False) != self.opening
                or reader.clock() >= self.deadline.timestamp()):
            raise RoundRuntimeBlocked('Current application source or operation changed')

    def bind_receipt(self, receipt):
        self.live_check()
        if self.receipt_json is not None or receipt.get('expiresAt') is not None:
            raise RoundRuntimeBlocked('Current application receipt already captured or expiring')
        self.receipt_json=json.dumps(receipt,sort_keys=True,allow_nan=False)

    def assert_receipt(self, receipt):
        self.live_check()
        if (self.reader.clock() >= self.deadline.timestamp() or self.receipt_json is None
                or json.dumps(receipt,sort_keys=True,allow_nan=False) != self.receipt_json):
            raise RoundRuntimeBlocked('Current application receipt membership changed')


class NativeApplicationCensusReader(
    _ApplicationWorkloadProjectionMixin,
    _WorkloadAbsenceEvidenceMixin,
):
    """Read existing journals plus every commissioned manager in one fence.

    ``owned_members`` is the durable denominator supplied by trusted composition,
    never discovered from the Pods that happened to answer. Bootstrap may supply
    an explicitly empty roster; run cleanup still requires a nonempty roster.
    This reader neither creates journals nor invokes worker mutation commands.
    """
    def __init__(self, driver, namespace, *, application_journal, route_journal,
                 manager_transport, clock=time.time, source_max_age_seconds=TEARDOWN_MAX_AGE_SECONDS,
                 lifecycle_servers=None, resident_manager_image=None, settled_applications=None,
                 live_workload_report=None, live_listener_activity=None):
        if (type(source_max_age_seconds) not in (int,float) or not math.isfinite(source_max_age_seconds)
                or source_max_age_seconds<=0):
            raise ValueError('Explicit positive application source freshness required')
        self.driver, self.namespace = driver, namespace
        self.application_journal, self.route_journal = application_journal, route_journal
        self.manager_transport, self.clock = manager_transport, clock
        self.source_max_age_seconds=source_max_age_seconds
        self.lifecycle_servers = lifecycle_servers
        self.settled_applications = settled_applications
        self.live_workload_report = live_workload_report
        self.live_listener_activity = live_listener_activity
        if resident_manager_image is not None and not re.fullmatch(r'[^@\s]+@sha256:[0-9a-f]{64}', resident_manager_image):
            raise ValueError('Pinned resident manager image required')
        self.resident_manager_image = resident_manager_image

    def capture(self, *, deadline_at, namespace_census, classification,
                resident_pod_uids, owned_members, scope_revision):
        return self._capture(deadline_at=deadline_at,namespace_census=namespace_census,
            classification=classification,resident_pod_uids=resident_pod_uids,
            owned_members=owned_members,scope_revision=scope_revision)

    def capture_current(self, *, qualification, **arguments):
        if type(qualification) is not _CurrentApplicationCapture:
            raise RoundRuntimeBlocked('Live current application source required')
        qualification.assert_open(self,arguments['namespace_census'],arguments['deadline_at'])
        result=self._capture(**arguments,_current=qualification)
        # "complete" certifies absence. A closed native census can also prove
        # the presence of a listener or flow and needs the same receipt binding.
        if result.get('nativeComplete') is True:
            qualification.bind_receipt(result)
        return result

    def _capture(self, *, deadline_at, namespace_census, classification,
                 resident_pod_uids, owned_members, scope_revision, _current=None, bootstrap_runtime_proof=None):
        if _current is not None:
            if type(_current) is not _CurrentApplicationCapture:
                raise RoundRuntimeBlocked('Typed current application source required')
            _current.assert_open(self,namespace_census,deadline_at)
        began = self.clock()
        result = dict(schemaVersion='cityverse.application-census/v1', complete=False,
            nativeComplete=False, namespace=self.namespace, revision=scope_revision, observedAt=began,
            expiresAt=began, evidenceRef='', activeJobs=None, inflightJobs=None,
            activeConsumers=None, applicationServers=None, undeclaredWorkloads=None,
            members=None, nativeReceipts=[], reasons=[])
        stopped_residents, idle_managers = frozenset(), set()
        try:
            def need(condition):
                if not condition:
                    raise ValueError('application_census_incomplete')

            stopped_residents = frozenset()
            runtime_evidence = None
            if bootstrap_runtime_proof is not None:
                from backend.onprem.domain.evidence.native_census import RuntimeAbsenceReceipt
                need(_current is not None and type(bootstrap_runtime_proof) is tuple
                     and len(bootstrap_runtime_proof) == 4)
                commission, physical, claims, physical_classification = bootstrap_runtime_proof
                need(type(physical) is RuntimeAbsenceReceipt and physical.commission_digest == commission.digest
                     and commission.namespace == self.namespace and json.loads(physical.native_json) == namespace_census)
                runtime_evidence = physical.revision

            need(isinstance(deadline_at, datetime) and deadline_at.tzinfo is not None
                 and isinstance(scope_revision, str) and bool(scope_revision))
            deadline = deadline_at.timestamp()
            def budget(*, list_fence=False):
                now = self.clock()
                need(began <= now < deadline)
                remaining = deadline - now
                # A fence includes both a server watch and an Exact LIST, each
                # queued in the shared native reader. Use the original deadline.
                return remaining if list_fence else min(10, remaining)

            budget()
            census = copy.deepcopy(namespace_census)
            need(census.get('complete') is True and census.get('namespaceComplete') is True
                 and census.get('ownersComplete') is True
                 and census.get('scope', {}).get('namespace') == self.namespace
                 and census.get('evidenceRef') and isinstance(classification, dict)
                 and type(owned_members) is list and type(resident_pod_uids) in (set, frozenset, list, tuple))
            source_time = census.get('observedAt')
            if isinstance(source_time, str):
                source_time = iso_datetime(source_time).timestamp()
            need(type(source_time) in (int, float) and math.isfinite(source_time)
                 and source_time <= began < deadline
                 and (_current is not None or began-source_time < self.source_max_age_seconds))
            expected = copy.deepcopy(owned_members)
            fields = ('podUid', 'containerId', 'container', 'restartCount', 'startedAt')
            need(all(type(m) is dict and all(m.get(k) is not None for k in fields) for m in expected))
            member_by_uid = {m['podUid']: m for m in expected}
            need(len(member_by_uid) == len(expected))

            def journals():
                budget()
                return {'applications': self.application_journal.observation_census(),
                        'routes': self.route_journal.observation_census()}

            def pods():
                raw = self.driver._read_kubectl('get', 'pods', '--chunk-size=0', '-o', 'json', timeout=budget())
                value = json.loads(raw) if isinstance(raw, str) else raw
                meta = value.get('metadata', {})
                need(type(value.get('items')) is list and type(meta) is dict
                     and isinstance(meta.get('resourceVersion'), str) and bool(meta['resourceVersion'])
                     and meta.get('continue', '') == ''
                     and ('remainingItemCount' not in meta or type(meta['remainingItemCount']) is int
                          and meta['remainingItemCount'] == 0))
                rows = value['items']
                need(all(type(p) is dict and p.get('metadata', {}).get('namespace') == self.namespace
                         and p['metadata'].get('uid') and not p['metadata'].get('deletionTimestamp') for p in rows))
                need(len({p['metadata']['uid'] for p in rows}) == len(rows))
                return value

            def scheduled_work():
                # Jobs can be queued without Pods; CronJobs/DaemonSets can spawn
                # work after a zero-Pod read. Do not exclude suspended objects.
                def read(resource):
                    value = self.driver._read_kubectl('get', resource, '--chunk-size=0', '-o', 'json', timeout=budget())
                    value = json.loads(value) if isinstance(value, str) else value
                    meta = value.get('metadata', {})
                    need(type(value.get('items')) is list and type(meta) is dict
                         and isinstance(meta.get('resourceVersion'), str) and bool(meta['resourceVersion'])
                         and meta.get('continue', '') == ''
                         and ('remainingItemCount' not in meta or type(meta['remainingItemCount']) is int and meta['remainingItemCount'] == 0))
                    return resource,value
                from concurrent.futures import ThreadPoolExecutor
                with ThreadPoolExecutor(max_workers=3) as pool:
                    return dict(pool.map(read,('jobs','cronjobs','daemonsets')))

            def native_lists():
                from concurrent.futures import ThreadPoolExecutor
                with ThreadPoolExecutor(max_workers=2) as pool:
                    pod_read=pool.submit(pods)
                    work_read=pool.submit(scheduled_work)
                    return pod_read.result(),work_read.result()

            before = journals()
            retired = self.settled_applications(before) if self.settled_applications else dict(targets={}, covered={})
            need(type(retired) is dict and type(retired.get('targets')) is dict
                 and type(retired.get('covered')) is dict)
            def fresh_retired(proof):
                need(type(proof.get('targets')) is dict and type(proof.get('covered')) is dict)
                for value in proof['targets'].values():
                    observed = value.get('observed_at')
                    need(type(observed) in (int,float) and math.isfinite(observed)
                         and began <= observed <= self.clock() < deadline)
            fresh_retired(retired)
            if bootstrap_runtime_proof is not None:
                stopped_residents = physical.qualify_application_sandboxes(
                    commission,physical_classification,claims,settled_targets=retired['targets'])
                need(stopped_residents <= set(resident_pod_uids)
                     and not stopped_residents.intersection(member_by_uid))
            opening,work = native_lists()
            rawpods = {p['metadata']['uid']: p for p in opening['items']}
            # A commissioned resident may have an idle manager before any run
            # owns jobs. Keep that native denominator separate from the durable
            # owned roster: never create a run ownership record from discovery.
            idle_managers = set()
            for uid in resident_pod_uids if self.resident_manager_image else ():
                pod = rawpods.get(uid, {})
                containers = [c for c in pod.get('spec', {}).get('containers', ()) if c.get('name') == 'traffic']
                if not containers or uid in member_by_uid or uid in stopped_residents:
                    continue
                need(len(containers) == 1 and containers[0].get('image') == self.resident_manager_image
                     and containers[0].get('command') == ['/usr/local/bin/cityverse-traffic-manager'])
                statuses = [s for s in pod.get('status', {}).get('containerStatuses', ()) if s.get('name') == 'traffic']
                need(len(statuses) == 1)
                state = statuses[0]
                member_by_uid[uid] = dict(podUid=uid, container='traffic', containerId=state.get('containerID'),
                    restartCount=state.get('restartCount'), startedAt=state.get('state', {}).get('running', {}).get('startedAt'))
                idle_managers.add(uid)
            def split_servers(rows):
                """Ready servers vs apps whose deployment is still unresolved (reported, never counted ready)."""
                return ([r for r in rows if not r.get('unresolved')],
                        [dict(target=r['target'], reason=r['reason'], state=r['state'], busy=r['busy'],
                              podUid=r['podUid'], runId=r['scenario']['scenarioRunId']) for r in rows if r.get('unresolved')])
            servers, unresolved = split_servers(
                self.lifecycle_servers(before['applications']) if self.lifecycle_servers else [])
            unresolved_targets = {r['target'] for r in unresolved}
            def checked_servers(rows):
                now = self.clock()
                def stamp(value):
                    need(type(value) in (int,float) and math.isfinite(value)
                         and value <= now
                         and (_current is not None or began-self.source_max_age_seconds <= value))
                for row in rows:
                    activity = row['activity']
                    stamp(activity['observed_at'])
                    directions = activity['per_direction']
                    need(type(directions) is dict and bool(directions))
                    need(activity['active_connections'] == sum(v['active_connections'] for v in directions.values()))
                    for direction, value in directions.items():
                        need(direction in ('ul','dl') and type(value['active_connections']) is int
                             and value['active_connections'] >= 0 and value['listening'] is True)
                        stamp(value['observed_at'])
                        tool = value['native_tool']
                        process, clock = tool['process'], tool['clock_mapping']
                        need(process['pid'] == 1 and process['pod_uid'] == row['endpoint']['pod_uid']
                             and tool['json_stream'] is True and tool['forceflush'] is True)
                        stamp(clock['wall_before']); stamp(clock['wall_after'])
                        need(clock['wall_before'] <= clock['wall_after']
                             and clock['boot_id'] == process['boot_id'])
                return rows
            checked_servers(servers)
            server_by_uid = {row['endpoint']['pod_uid']: row for row in servers}
            unresolved_uids = set()
            need(len(server_by_uid) == len(servers)
                 and set(server_by_uid).isdisjoint(set(resident_pod_uids) | set(member_by_uid)))
            for uid, entry in classification.items():
                if entry.get('category') != 'application':
                    need(uid not in server_by_uid and entry.get('category') in {'nf', 'ran', 'platform'})
                    continue
                # Capacity and the native application journal independently
                # classify this same Pod. Join the original allocation claim.
                if entry.get('instance_id') in unresolved_targets and uid not in server_by_uid:
                    target = entry['instance_id']
                    run = next(r['runId'] for r in unresolved if r['target'] == target)
                    pin = next(r['podUid'] for r in unresolved if r['target'] == target)
                    # A journaled Pod pin is the incarnation; a same-claim Pod with another UID is foreign.
                    need(entry.get('deployment_claim_id') == 'app-' + digest([target, 'Pod'])[:48]
                         and entry.get('owner_id') == run and (pin is None or pin == uid))
                    unresolved_uids.add(uid)
                    continue
                need(uid in server_by_uid)
                server = server_by_uid[uid]
                scenario, target = server['scenario'], server['target']
                request = scenario['request']
                need(entry.get('deployment_claim_id') == 'app-' + digest([target, 'Pod'])[:48]
                     and entry.get('owner_id') == scenario['scenarioRunId']
                     and entry.get('operation_id') == request['operationId']
                     and entry.get('instance_id') == target == scenario['instanceId']
                     and entry.get('site_id') == request['siteId'])
            def comparable_pod(pod):
                if pod is None:
                    return None
                pod = copy.deepcopy(pod)
                pod.setdefault('apiVersion', 'v1')
                pod.setdefault('kind', 'Pod')
                pod.get('metadata', {}).pop('managedFields', None)
                return pod
            for uid, row in server_by_uid.items():
                # Kubectl's list and named reads can serialize the same resource
                # differently. Keep UID, resourceVersion, spec and status exact.
                need(comparable_pod(rawpods.get(uid)) == comparable_pod(row['pod']))
            projected = {p['uid']: p for p in census['pods']}
            need(set(rawpods) == set(projected))
            for uid, pod in rawpods.items():
                # NativeCityInventory uses tagged SHA256; the application
                # journal's historical compact digest is bare hex. These two
                # exact encodings denote the same bytes, not a weaker match.
                spec_digest = digest(pod.get('spec', {}))
                need(projected[uid]['configuration_digest'] in {spec_digest, 'sha256:' + spec_digest})
                managers = [c for c in pod.get('spec', {}).get('containers', [])
                            if c.get('name') == 'traffic' or c.get('command') == ['/usr/local/bin/cityverse-traffic-manager']]
                known_listener = ((uid in server_by_uid or uid in unresolved_uids) and
                                  all(c.get('command', [])[:1] == ['iperf3'] for c in managers))
                need(not managers or known_listener or uid in member_by_uid or uid in stopped_residents)
            known = set(classification) | set(resident_pod_uids) | set(member_by_uid) | set(server_by_uid)
            need(known == set(rawpods) and set(member_by_uid).isdisjoint(set(classification)))
            controllers = [c for rows in census['controllers'].values() for c in rows]
            declared = {c['owner_uid'] for c in classification.values() if c['category'] != 'application'}
            # ReplicaSets are intermediate owners; every top-level controller
            # must be represented by an exact renderer-classified workload.
            need(all(c['uid'] in declared or c['kind'] == 'ReplicaSet' and
                     any(o.get('uid') in declared and o.get('controller') is True for o in c['owner_references'])
                     for c in controllers))
            need(not any(v['items'] for v in work.values()))
            for uid, member in member_by_uid.items():
                pod = rawpods[uid]
                states = [s for s in pod.get('status', {}).get('containerStatuses', [])
                          if s.get('name') == member['container']]
                need(member['container'] == 'traffic' and len(states) == 1)
                state = states[0]
                image = next(c['image'] for c in pod['spec']['containers'] if c['name']=='traffic')
                pin = re.search(r'@sha256:([0-9a-f]{64})$', image)
                need(type(member['restartCount']) is int and member['restartCount'] >= 0
                     and state.get('restartCount') == member['restartCount']
                     and state.get('containerID') == member['containerId']
                     and isinstance(member['startedAt'], str) and bool(member['startedAt'])
                     and state.get('state', {}).get('running', {}).get('startedAt') == member['startedAt']
                     and pin is not None and isinstance(state.get('imageID'), str)
                     and state['imageID'].endswith('sha256:'+pin.group(1)))

            def native():
                receipts = []
                for uid in sorted(member_by_uid):
                    request_timeout = budget()
                    receipt = self.manager_transport.census(rawpods[uid], timeout=request_timeout)
                    now = self.clock()
                    resolution = time.get_clock_info('time').resolution
                    need(type(receipt) is dict and receipt.get('schemaVersion') == 'cityverse.traffic-manager-census/v1'
                         and receipt.get('complete') is True and receipt.get('namespace') == self.namespace
                         and receipt.get('podUid') == uid and receipt.get('evidenceRef')
                         and all(isinstance(receipt.get(k), str) and receipt[k]
                                 for k in ('bootId', 'netns', 'managerStartTicks', 'processRevision'))
                         and all(type(receipt.get(k)) is int and receipt[k] >= 0
                                 for k in ('controlRevision', 'activeJobs', 'inflightJobs'))
                         and type(receipt.get('jobs')) is list and type(receipt.get('processes')) is list
                         and all(type(receipt.get(k)) in (int, float) and math.isfinite(receipt[k])
                                 for k in ('observedAt', 'closedAt'))
                         and type(resolution) in (int, float) and math.isfinite(resolution) and 0 < resolution < request_timeout
                         and began-resolution <= receipt['observedAt'] <= receipt['closedAt'] <= now+resolution
                         and now < deadline)
                    need(all(type(j) is dict and isinstance(j.get('jobRef'), str) and j['jobRef']
                             and isinstance(j.get('roundId'), str) and j['roundId']
                             and type(j.get('generation')) is int and j['generation'] > 0
                             and j.get('role') in {'server', 'client'}
                             and j.get('state') in {'ARMED', 'LISTENING', 'RUNNING', 'SEALED', 'CANCELLED', 'FAILED', 'STOPPED'}
                             for j in receipt['jobs']))
                    need(len({j['jobRef'] for j in receipt['jobs']}) == len(receipt['jobs'])
                         and receipt['activeJobs'] == sum(j['state'] in {'ARMED','LISTENING','RUNNING'} for j in receipt['jobs']))
                    if uid in idle_managers:
                        need(not receipt['jobs'] and not receipt['processes'] and receipt['inflightJobs'] == 0)
                    elif self.resident_manager_image:
                        owners = member_by_uid[uid].get('runOwners', [])
                        need(all(dict(roundId=j['roundId'], generation=j['generation']) in owners for j in receipt['jobs']))
                        need(all(p.get('jobRef') in {j['jobRef'] for j in receipt['jobs']}
                                 for p in receipt['processes']))
                    need(all(type(p) is dict and all(isinstance(p.get(k), str) and p[k].isdigit() and int(p[k]) > 0
                             for k in ('pid', 'startTicks', 'processGroup')) and p.get('connectionEpoch')
                             for p in receipt['processes']))
                    receipts.append(receipt)
                return receipts

            first = native()
            last = native()
            stable = lambda rows: [{k: v for k, v in r.items() if k not in
                {'observedAt', 'closedAt', 'evidenceRef'}} for r in rows]
            need(stable(first) == stable(last))
            closing,closed_work=native_lists()
            fence_refs=[]
            def same_list(resource,first,last,*,name=None):
                if first==last:return True
                if first.get('items')!=last.get('items'):return False
                watch=getattr(self.driver,'read_list_fence',None)
                if not callable(watch):return False
                selector=('--field-selector','metadata.name='+name) if name is not None else ()
                proof=watch(('get',resource,*selector,'--chunk-size=0','-o','json'),
                    first['metadata']['resourceVersion'],last['metadata']['resourceVersion'],
                    timeout=budget(list_fence=True))
                body=proof.get('closingList',{})
                okay=(proof.get('complete') is True and proof.get('changed') is False
                    and proof.get('openingVersion')==first['metadata']['resourceVersion']
                    and proof.get('requestedClosingVersion')==last['metadata']['resourceVersion']
                    and proof.get('closingVersion')==body.get('metadata',{}).get('resourceVersion')
                    and body.get('items')==first['items']
                    and body.get('metadata',{}).get('continue','')==''
                    and ('remainingItemCount' not in body.get('metadata',{}) or
                        type(body['metadata']['remainingItemCount']) is int and body['metadata']['remainingItemCount']==0))
                if okay:fence_refs.append(digest({k:v for k,v in proof.items() if k!='closingList'}))
                return okay
            from concurrent.futures import ThreadPoolExecutor
            with ThreadPoolExecutor(max_workers=4) as pool:
                reads=[pool.submit(same_list,'pods',opening,closing)]
                reads.extend(pool.submit(same_list,key,work[key],closed_work[key]) for key in work)
                need(all(future.result() for future in reads))
            need(before == journals())
            closing_ready, closing_unresolved = split_servers(
                self.lifecycle_servers(before['applications']) if self.lifecycle_servers else [])
            closing_servers = checked_servers(closing_ready)
            need(unresolved == closing_unresolved)
            def listener_fence(value):
                if isinstance(value, dict):
                    return {k:listener_fence(v) for k,v in value.items()
                            if k not in ('observed_at', 'clock_mapping')}
                if isinstance(value, list):
                    return [listener_fence(v) for v in value]
                return value
            need(listener_fence(servers) == listener_fence(closing_servers))
            need(before == journals())
            budget()
            closing_retired = self.settled_applications(before) if self.settled_applications else dict(targets={}, covered={})
            fresh_retired(closing_retired)
            need(_retired_lists_match(listener_fence(retired),listener_fence(closing_retired),same_list))
            need(before == journals())
            # Every durable consumer/claim/lease table is included. An unknown
            # record or outstanding reservation prevents an empty-app proof.
            tables = {**before['applications'], **before['routes']}
            registry_rows = sum(len(rows) for name, rows in tables.items() if name != 'revision')
            covered = retired['covered']
            need(all(name in tables and name != 'revision' and type(keys) is list
                     and len(keys) == len(set(keys))
                     and set(keys) <= {row[0] for row in tables[name]} for name, keys in covered.items()))
            unresolved_rows = registry_rows - sum(len(keys) for keys in covered.values())
            native_jobs = sum(r['activeJobs'] for r in last)
            inflight = sum(r['inflightJobs'] for r in last)
            consumers = sum(len(r['processes']) for r in last)
            consumers += sum(row['activity']['active_connections'] for row in servers)
            server_uids = set(member_by_uid)-set(resident_pod_uids)
            server_uids.update(server_by_uid)
            server_uids.update(unresolved_uids)
            server_uids.update(r['podUid'] for r in last if any(j['role']=='server' for j in r['jobs'])
                               or any(p.get('mode')=='server' for p in r['processes']))
            server_uids.update(json.loads(raw)['pod_uid'] for key,raw in before['routes']['service_route_apps']
                               if key not in retired['targets'])
            result.update(nativeComplete=True, nativeReceipts=first+last, activeJobs=native_jobs,
                inflightJobs=inflight, activeConsumers=consumers,
                applicationServers=len(server_uids), undeclaredWorkloads=0,
                members=[dict({key: m[key] for key in fields}, processesAbsent=not next(r for r in last if r['podUid'] == m['podUid'])['processes'])
                         for m in expected], journalRevision=digest(before), routeCensus=before['routes'],
                applicationJournalCensus=before['applications'], registryRows=registry_rows,
                lifecycleServers=servers, unresolvedApplications=unresolved,
                settledApplications=retired, settledApplicationsClosing=closing_retired,
                managerPods=[dict(podUid=uid, nodeName=rawpods[uid].get('spec', {}).get('nodeName'),
                    image=next(c['image'] for c in rawpods[uid]['spec']['containers'] if c['name']=='traffic'))
                    for uid in member_by_uid],
                observedAt=min([source_time, began]+[r['observedAt'] for r in first]),
                expiresAt=None if _current is not None else min(deadline, source_time+self.source_max_age_seconds),
                evidenceRef='application-census:'+digest([before, opening, first, last,servers,closing_servers,
                    unresolved,retired,closing_retired,sorted(fence_refs),runtime_evidence]))
            # Nonempty historical/active registries require exact lifecycle
            # reconciliation, never silently treated as stopped consumers.
            result['complete'] = unresolved_rows == 0 and not (native_jobs or inflight or consumers or server_uids)
            if unresolved_rows:
                result['reasons'] = ['durable_application_records_require_reconciliation']
            return result
        except Exception as error:
            # No remote text, reservation token, SQL values or secrets escape.
            import logging
            import traceback
            logging.getLogger(__name__).warning(
                'Native application capture blocked reasonCode=application_census_source_or_fence_unavailable errorType=%s frames=%s currentCapture=%s hasBootstrapRuntimeProof=%s stoppedCount=%s ownedCount=%s idleCount=%s',
                type(error).__name__, [(frame.filename, frame.name, frame.lineno)
                    for frame in traceback.extract_tb(error.__traceback__)],
                _current is not None,bootstrap_runtime_proof is not None,len(stopped_residents),
                len(owned_members) if type(owned_members) is list else None,len(idle_managers))
            result['reasons'] = ['application_census_source_or_fence_unavailable']
            return result

    @staticmethod
    def application_facts(receipt, *, endpoint_records=(), profile_bindings=None, current_capture=None):
        from backend.onprem.domain.city.observations import (
            ApplicationCensus,
            ApplicationInstance,
            ApplicationConsumer,
            ApplicationEndpoint,
            EndpointBackend,
        )
        from backend.onprem.domain.city.evidence import Evidence
        from backend.onprem.domain.city.profiles import ProfileCatalog, ProfileRecord
        from backend.onprem.domain.city.validation import ProfilePin
        if receipt.get('expiresAt') is None:
            if type(current_capture) is not _CurrentApplicationCapture:
                raise RoundRuntimeBlocked('Current application projection requires its live source')
            current_capture.assert_receipt(receipt)
        empty = receipt.get('complete') is True and all(type(receipt.get(k)) is int and receipt[k] == 0
            for k in ('activeJobs', 'inflightJobs', 'activeConsumers', 'applicationServers', 'undeclaredWorkloads'))
        evidence = Evidence(source='native-application-census',
            observed_at=datetime.fromtimestamp(receipt['observedAt'], timezone.utc),
            valid_until=(None if receipt['expiresAt'] is None else
                         datetime.fromtimestamp(receipt['expiresAt'], timezone.utc)),
            revision=receipt['revision'], scope='city', completeness='complete' if empty else 'partial',
            evidence_refs=(receipt['evidenceRef'],) if receipt.get('evidenceRef') else ())
        if empty:
            return ApplicationCensus(instances=(), endpoints=(), traffic_runs=(), evidence=evidence)
        # Fixed lifecycle-owned iperf listeners are not traffic-manager jobs.
        # Their authority, immutable template, native UID and listener readback
        # were joined by the commissioned provider inside the same census fence.
        servers = receipt.get('lifecycleServers')
        unresolved = receipt.get('unresolvedApplications') or ()
        if (servers or unresolved) and receipt.get('nativeComplete') is True:
            try:
                import msgspec
                instances, endpoints = [], []
                if not NativeApplicationCensusReader._lifecycle_registry_closed(receipt, servers):
                    raise ValueError('application_durable_registry_scope_unresolved')
                targets = {row['target'] for row in servers} | {row['target'] for row in unresolved}
                retired = set(receipt.get('settledApplications', {}).get('targets', {}))
                if any(key not in targets | retired for key, _ in receipt['routeCensus']['service_route_apps']):
                    raise ValueError('mixed_application_server_scope_unavailable')
                if any(job['role'] == 'server' for manager in receipt['nativeReceipts'] for job in manager['jobs']):
                    raise ValueError('mixed_application_manager_server_scope_unavailable')
                for row in servers:
                    target, scenario, native = row['target'], row['scenario'], row['endpoint']
                    record = profile_bindings[target]
                    record, profile = ProfileCatalog((record,)).resolve(record.ref, 'application')
                    if native['owner_id'] != scenario['scenarioRunId'] or native['ready'] is not True:
                        raise ValueError('lifecycle_server_owner_or_readiness_changed')
                    if native.get('workload_protocol') == 'udp' and native.get('direction_ports'):
                        # The directional endpoint read verified both TCP negotiation
                        # and UDP data at each port in Service and EndpointSlice.
                        directions = {'ul': 'uplink', 'dl': 'downlink'}
                        expected = {(directions[k], number, transport) for k, number in native['direction_ports'].items()
                                    for transport in ('TCP', 'UDP')}
                        ports = tuple(p for p in profile.ports or ()
                                      if (p.direction, p.port, p.protocol) in expected)
                        complete = len(ports) == len(expected) and {(p.direction, p.port, p.protocol) for p in ports} == expected
                    else:
                        ports = tuple(p for p in profile.ports or ()
                            if p.port == native['port'] and p.protocol == native['protocol'].upper())
                        complete = len(ports) == 1
                    if not complete:
                        raise ValueError('lifecycle_server_port_not_pinned')
                    def source(scope):
                        return msgspec.structs.replace(evidence, completeness='complete', scope=scope)
                    proof = source('application:'+target)
                    incarnation = digest([native['pod_uid'], native['container_id'], native['restart_count']])
                    consumers = () if row['activity']['active_connections'] == 0 else None
                    instances.append(ApplicationInstance(target,
                        ProfilePin(record.ref, record.version, record.digest, record.kind),
                        profile.server_image_ref, None, 'managed', native['owner_id'],
                        scenario['scenarioRunId'], scenario['request']['siteId'], row['hostRef'],
                        incarnation, (native['pod_uid'],), native['owner_id'], profile.resources,
                        'ready', 'healthy', 'accepting', None, consumers, proof))
                    backend = EndpointBackend(native['pod_uid'], target, incarnation,
                        native['receiver_address'], ports, source('backend:'+native['endpoint_id']+':'+native['pod_uid']))
                    endpoints.append(ApplicationEndpoint(native['endpoint_id'], str(native['endpoint_revision']),
                        target, incarnation, 'ip', native['address'], None, ports, (native['address'],),
                        source('resolution:'+native['endpoint_id']), (backend,), None,
                        source('endpoint:'+native['endpoint_id'])))
                for item in unresolved:
                    # Reported as an instance whose readiness/health/admission are unknown; the
                    # census stays complete for everything else and never claims it serves flows.
                    target = item['target']
                    record, profile = ProfileCatalog((profile_bindings[target],)).resolve(
                        profile_bindings[target].ref, 'application')
                    instances.append(ApplicationInstance(target,
                        ProfilePin(record.ref, record.version, record.digest, record.kind),
                        profile.server_image_ref, None, 'managed', item['runId'], item['runId'],
                        None, None, digest([target, 'unresolved']), (), item['runId'], profile.resources,
                        'unknown', 'unknown', 'unknown', None, None,
                        msgspec.structs.replace(evidence, completeness='complete', scope='application:'+target)))
                return ApplicationCensus(tuple(instances), tuple(endpoints), None,
                    msgspec.structs.replace(evidence, completeness='complete'))
            except (KeyError, TypeError, ValueError, LookupError):
                return ApplicationCensus(None, None, None, evidence)
        # Explicit target->catalog record bindings are startup authority, never
        # inferred from a template/name/image. Native endpoint records are the
        # same-frame exact reads retained by CityFlowFactReader.
        try:
            if receipt.get('nativeComplete') is not True or not isinstance(profile_bindings, dict):
                raise ValueError('application_profile_mapping_unavailable')
            route_apps = {key: json.loads(raw) for key, raw in receipt['routeCensus']['service_route_apps']}
            native = {r['podUid']: r for r in receipt['nativeReceipts']}
            pods = {p['podUid']: p for p in receipt['managerPods']}
            endpoints = {r['target_id']: r for r in endpoint_records}
            if len(endpoints) != len(endpoint_records) or not endpoints or set(endpoints) != set(route_apps):
                raise ValueError('application_endpoint_scope_incomplete')
            instances, projected = [], []
            for target, endpoint in endpoints.items():
                record = profile_bindings[target]
                if type(record) is not ProfileRecord:
                    raise ValueError('typed_profile_record_required')
                record, profile = ProfileCatalog((record,)).resolve(record.ref, 'application')
                uid, app = endpoint['pod_uid'], route_apps[target]
                manager, pod = native[uid], pods[uid]
                if (app['pod_uid'] != uid or app['owner_id'] != endpoint['owner_id']
                        or type(app['accepting']) is not bool or not endpoint.get('scenario_run_id')
                        or pod['image'] != profile.server_image_ref
                        or type(endpoint.get('observed_at')) not in (int, float)
                        or not receipt['observedAt'] <= endpoint['observed_at']
                        or endpoint['observed_at'] > (current_capture.reader.clock() if current_capture is not None
                                                     else receipt['expiresAt'])
                        or current_capture is None and endpoint['observed_at'] == receipt['expiresAt']):
                    raise ValueError('application_owner_incarnation_or_profile_changed')
                matched_ports = tuple(p for p in profile.ports or ()
                    if p.port == endpoint['port'] and p.protocol == endpoint['protocol'].upper())
                if len(matched_ports) != 1:
                    raise ValueError('application_endpoint_port_not_pinned')
                endpoint_revision = endpoint['endpoint_revision']
                if (type(endpoint_revision) not in (str, int)
                        or not re.fullmatch(r'0|[1-9][0-9]*', str(endpoint_revision))):
                    raise ValueError('application_endpoint_revision_invalid')
                incarnation = digest([uid, manager['bootId'], manager['netns'], manager['managerStartTicks']])
                def source(scope):
                    return Evidence(source='native-application-census', observed_at=evidence.observed_at,
                        valid_until=evidence.valid_until, revision=evidence.revision, scope=scope,
                        completeness='complete', evidence_refs=evidence.evidence_refs)
                consumers = []
                for job in manager['jobs']:
                    if job['role'] != 'server' or job['roundId'] != endpoint['scenario_run_id']:
                        raise ValueError('application_foreign_consumer')
                    state = 'active' if job['state'] in {'ARMED', 'LISTENING', 'RUNNING'} else 'stopped'
                    consumers.append(ApplicationConsumer(job['jobRef'], job['roundId'], state,
                        source('consumer:'+target+':'+job['jobRef'])))
                if manager['inflightJobs']:
                    raise ValueError('application_inflight_consumer_unknown')
                live_jobs = {j['jobRef'] for j in manager['jobs'] if j['state'] in {'ARMED', 'LISTENING', 'RUNNING'}}
                if any(p.get('jobRef') not in live_jobs for p in manager['processes']):
                    raise ValueError('application_unowned_native_consumer')
                instances.append(ApplicationInstance(target,
                    ProfilePin(record.ref, record.version, record.digest, record.kind),
                    profile.server_image_ref, None, 'managed', endpoint['owner_id'],
                    endpoint['scenario_run_id'], None, None, incarnation, (uid,),
                    None, None, 'unknown', 'unknown', 'accepting' if app['accepting'] else 'closed',
                    None, tuple(consumers), source('application:'+target)))
                address = endpoint['address']
                import ipaddress
                address = str(ipaddress.ip_address(address))
                endpoint_id = endpoint['endpoint_id']
                backend = EndpointBackend(uid, target, incarnation, address, matched_ports,
                    source('backend:'+endpoint_id+':'+uid))
                projected.append(ApplicationEndpoint(endpoint['endpoint_id'], str(endpoint_revision),
                    target, incarnation, 'ip', address, None, matched_ports, (address,), source('resolution:'+endpoint_id),
                    (backend,), None, source('endpoint:'+endpoint_id)))
            # Workload completion/measurements are deliberately not manufactured
            # from a binding or native process census.
            return ApplicationCensus(instances=tuple(instances), endpoints=tuple(projected),
                                     traffic_runs=None, evidence=evidence)
        except (KeyError, TypeError, ValueError, LookupError):
            return ApplicationCensus(instances=None, endpoints=None, traffic_runs=None, evidence=evidence)
