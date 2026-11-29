from __future__ import annotations

from backend.onprem.core.time_codec import iso_datetime
from datetime import datetime, timezone
from pathlib import Path
import json


def configured_scenario_application_deployment(context, controller):
    """Narrow application CREATE authority; never inherits bootstrap targets.

    The same enrolled host fence and six-journal census protect admission and
    send. Exact run/parent/slot/template authority replaces bootstrap ownership,
    not source pins, time limits or capacity ceilings.
    """
    from contextlib import contextmanager
    from contextvars import ContextVar
    from datetime import timedelta
    from backend.onprem.domain.intents.bootstrap_continuation import require
    from backend.onprem.runtime.resources.city_deployment_executor import CityDeploymentExecutor
    from backend.onprem.domain.intents.contracts import compact_json_digest as digest
    from backend.onprem.core.struct_digest import digest as definition_digest
    from backend.onprem.runtime.resources.application_readback import application_manifest
    from backend.onprem.storage.scenario.queue import ScenarioScheduleRepository

    commission = context.bootstrap_commission
    repository = context.city_allocation_repository
    gate = context.city_deployment_host_gate
    sources = context.city_deployment_sources
    dispatch_pin = ContextVar('scenario_application_dispatch_pin', default=None)

    def sources_current():
        context.city_deployment_authority(ownership=False)
        app = context.city_observation_configuration.read()['applications']
        require(app is not None and str(controller.journal.path) == app['applicationJournal']
                and controller.slots == app['slots'] and controller.templates == app['templates']
                and controller.client.context == commission.context
                and controller.client.namespace == commission.namespace,
                'Application deployment source pins differ')
        return app

    @contextmanager
    def fence():
        sources_current()
        with gate.enter(mutation=True, commission_digest=commission.digest,
                        context=commission.context, namespace=commission.namespace):
            sources_current()
            token = dispatch_pin.set(None)
            try:
                yield
            finally:
                dispatch_pin.reset(token)

    def validate(row):
        app = sources_current()
        manifest = row['payload']['request']['manifest']
        kind, instance = manifest.get('kind'), manifest.get('metadata', {}).get('name')
        require(row['owner_kind'] == 'allocation' and kind in {'Pod', 'Service'},
                'Only exact scenario application Pod and Service are authorized')
        instances = [r for r in controller.journal.scenario_instances() if r['instanceId'] == instance]
        require(len(instances) == 1, 'Exact scenario application journal parent required')
        application = instances[0]
        run, demand_id, request = application['scenarioRunId'], application['demandId'], application['request']
        current = context.round_ledger.authority.read()
        current, producer = context.round_ledger.authority.iteration_context(run, current['principalId'])
        from backend.onprem.domain.intents.allocations import AllocationScope
        scope = AllocationScope.from_record(current['cityScope'])
        require(current['state'] == 'starting_traffic' and producer['stage'] == 'starting'
                and producer['generation'] == 1 and not controller.journal.scenario_run(run).get('stop')
                and application['state'] == 'pending'
                and (scope.valid_until is None or scope.valid_until > datetime.now(timezone.utc))
                and scope.principal_id == current['principalId']
                and (scope.allocation_id, scope.demand_id) == (producer['allocationId'],producer['demandId']),
                'Scenario no longer authorizes application creation')
        with context.round_ledger.database.readonly_connection(snapshot=True) as db:
            definitions = ScenarioScheduleRepository._city_definitions(db, commission.city.config_revision, run)
        require(len(definitions) == 1 and definition_digest(definitions[0]) == producer['cityScenarioDefinitionDigest'],
                'Application immutable scenario definition changed')
        demands = [d for d in definitions[0].demands if d.demand_id == demand_id]
        require(len(demands) == 1, 'Application demand is outside the exact scenario')
        base = app['slots'].get(application['slotId'])
        require(base is not None and application['slotId'] in app['profileBindings'],
                'Application slot is not commissioned')
        template = app['templates'][base['template_id']]
        record, profile = commission.source_profile(app['profileBindings'][application['slotId']], 'application')
        server = [c for c in template['pod']['spec']['containers'] if c['name'] == template['container']]
        require(record.ref == demands[0].application_profile_ref and len(server) == 1
                and server[0]['image'] == profile.server_image_ref, 'Application profile or image differs')
        expected_instance = 'app-' + digest([run, demand_id])[:40]
        expected_operation = 'app-' + digest([run, demand_id])
        slot = dict(base, pod_name=expected_instance, service_name=expected_instance, endpoint_id=expected_instance)
        require(instance == expected_instance and application['slot'] == slot
                and row['id'] == 'app-' + digest([instance, kind])[:48]
                and row['owner_ref'] == producer['allocationId'] == request['allocationId']
                and row['operation_id'] == expected_operation == request['operationId']
                and row['site_id'] == request['siteId'] == commission.city.definition.bootstrap.central_site_id
                and request['scenarioRunId'] == run and request['demandId'] == demand_id
                and request['slotId'] == application['slotId']
                and request['slotDigest'] == digest(base) and request['profileDigest'] == digest(template)
                and request['nodeId'] in base['node_ids'], 'Application exact parent identity differs')
        allocation = repository.get_allocation(producer['allocationId'], current['principalId'])
        demand = repository.get_demand(producer['demandId'])
        require(allocation is not None and allocation['status'] == 'active'
                and demand is not None and demand['status'] == 'accepted'
                and demand['allocation_id'] == allocation['id'] and demand['round_id'] == run,
                'Application allocation demand authority differs')
        parent = controller.journal.target(instance)
        commands = [(key, command) for key, command in controller.journal.commands()
                    if key == parent.get('busy')]
        require(parent.get('owner_id') == run and parent.get('operation_id') == expected_operation
                and len(commands) == 1 and commands[0][1]['action'] == 'deploy'
                and commands[0][1]['phase'] == 'dispatching_' + kind.lower(),
                'Exact application deployment command is not dispatching')
        expected = application_manifest(slot, template, target=instance, owner_id=run,
            operation_id=expected_operation, node_id=request['nodeId'], namespace=commission.namespace,
            kind=kind, node_hostname=request['nodeHostname'])
        if kind == 'Pod':
            _, cpu, memory = CityDeploymentExecutor._envelope(expected)
            require((cpu, memory) == (profile.resources.cpu_millicores, profile.resources.memory_bytes),
                    'Application template resource envelope differs from typed profile')
        expected['metadata']['labels'].update({'cityverse.io/deployment-claim': row['id'],
                                               'cityverse.io/deployment-owner': 'allocation'})
        require(manifest == expected and row['target_key'] == '/'.join((commission.context,
                commission.namespace, kind, instance))
                and row['payload']['request']['request_digest'] == 'sha256:' + digest(expected),
                'Application native template or resource requests changed')
        # Each native receiver is keyed by (run, demand_id), including when
        # several demands select the same commissioned application profile.
        return (current, producer, application, allocation, demand, parent, commands, demands[0].ue_id)

    def pre_admission(row):
        dispatch_pin.set(validate(row))

    def final_guard(row):
        require(row['status'] == 'held' and repository.deployment_claim(row['id']) == row
                and datetime.now(timezone.utc) < iso_datetime(row['payload']['expires_at'], normalize_z=False),
                'Application deployment claim expired or changed')
        require(dispatch_pin.get() is not None and validate(row) == dispatch_pin.get(),
                'Application authority changed during admission')

    def artifact(image):
        app = sources_current()
        require(any(image == c['image'] for t in app['templates'].values()
                    for c in t['pod']['spec']['containers']), 'Application artifact is not commissioned')

    def capacity(*, deadline_at):
        sources_current()
        deadline_at = min(deadline_at, datetime.now(timezone.utc) +
                          timedelta(milliseconds=commission.observation_operation_timeout_ms))
        pin = dispatch_pin.get()
        population_scope = {}
        if pin is not None:
            residents = [b for b in commission.bindings if b.ue_id == pin[-1]]
            require(len(residents) == 1, 'Receiver demand has no unique commissioned resident')
            population_scope = dict(population_reader=sources['population_reader'],
                population_bindings=sources['population_bindings'], receiver_supi=residents[0].supi)
        with context.city_deployment_execution_scope(deadline_at):
            return sources['inventory'].deployment_capacity(commission=commission,
                journal_sources=sources['journal_sources'], repository=repository,
                manifest_binding=sources['manifest_binding'], accounting_policy=sources['accounting_policy'],
                admission_profile=sources['admission_profile'], deadline_at=deadline_at,
                bootstrap_parent_bindings=context.city_deployment_parent_bindings, **population_scope)

    def remove_dispatch(*, target, pin, command_key, native, body, deadline_at):
        """Manual app-only DELETE: same host fence, exact durable handoff/CAS."""
        from hashlib import sha256
        from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
        require(deadline_at is not None and deadline_at.tzinfo is not None
                and datetime.now(timezone.utc) < deadline_at
                and deadline_at <= datetime.now(timezone.utc) + timedelta(seconds=30),
                'Bounded application cleanup deadline required')
        kind = pin.get('kind')
        require(kind in {'Pod', 'Service'}, 'Only application Pod and Service removal is authorized')
        plural = 'pods' if kind == 'Pod' else 'services'

        def authority():
            sources_current()
            current = context.round_ledger.authority.read()
            run = current.get('roundId')
            with context.round_ledger.database.readonly_connection(snapshot=True) as db:
                raw = db.execute('SELECT snapshot,released FROM rounds WHERE round_id=?', (run,)).fetchone()
                producer = json.loads(raw[0]) if raw else {}
            handoff = producer.get('applicationHandoff', {})
            identity = handoff.get('identity', {})
            require(current.get('state') == 'releasing_current' and raw is not None and not raw[1]
                    and producer.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1'
                    and producer.get('generation') == 1 and producer.get('stage') != 'completed'
                    and identity.get('roundId') == run and identity.get('principalId') == current.get('principalId')
                    and handoff.get('paused') is False and handoff.get('phase') == 'results-saved',
                    'Current exact manual application handoff required')
            instances = [r for r in controller.journal.scenario_instances(run) if r['instanceId'] == target]
            require(len(instances) == 1, 'Exact run-owned application required for cleanup')
            instance = instances[0]
            slot, template = controller._slot(target)
            request = instance['request']
            base = controller.slots[instance['slotId']]
            require(target == 'app-' + digest([run, instance['demandId']])[:40]
                    and request['scenarioRunId'] == run and request['slotId'] == instance['slotId']
                    and request['slotDigest'] == digest(base) and request['profileDigest'] == digest(template)
                    and request['allocationId'] == producer['allocationId']
                    and pin['name'] == slot['pod_name' if kind == 'Pod' else 'service_name']
                    and pin['owner_id'] == run and pin['operation_id'] == request['operationId'],
                    'Application cleanup parent/slot/owner changed')
            parent = controller.journal.target(target)
            commands = [c for key,c in controller.journal.commands() if key == command_key]
            require(parent['busy'] == command_key and parent['owner_id'] == run and pin in parent['resources']
                    and len(commands) == 1 and commands[0]['action'] == 'remove'
                    and commands[0]['phase'] == 'deleting_' + kind.lower()
                    and commands[0]['authority']['owner_id'] == run
                    and commands[0]['authority']['operation_id'] == identity['commandKey'] + ':remove',
                    'Exact application removal dispatch command required')
            saved_run = controller.journal.scenario_run(run)
            saved = saved_run.get('saved', {})
            stopped = saved_run.get('stopped', {})
            require(handoff['receipts'].get('results-saved') == saved
                    and saved.get('state') == 'saved' and saved.get('scenarioRunId') == run
                    and stopped.get('operationId') == identity['commandKey']
                    and stopped.get('evidence', {}).get('complete') is True
                    and stopped['evidence'].get('native_absent') is True,
                    'Durable stopped/saved application evidence required')
            result_path = Path(saved['path'])
            require(result_path.is_file() and not result_path.is_symlink()
                    and sha256(result_path.read_bytes()).hexdigest() == saved['sha256'],
                    'Application result artifact changed before removal')
            claim = repository.deployment_claim('app-' + digest([target, kind])[:48])
            require(claim is not None and claim['owner_kind'] == 'allocation'
                    and claim['owner_ref'] == producer['allocationId'] == request['allocationId']
                    and claim['operation_id'] == request['operationId'] and claim['status'] == 'committed',
                    'Application original capacity claim required')
            return current, producer, instance, parent, commands, saved_run, claim

        with deadline_scope(NativeDeadline.at(deadline_at.timestamp())):
            with fence():
                before = authority()
                state = controller.inspect(target)
                require(state['active_connections'] == 0 and state['endpoint_references'] == 0
                        and state['accepting'] is False and state['owner_id'] == before[0]['roundId'],
                        'Fresh zero application consumers required before delete')
                rows = controller.client.call('get', plural, '--field-selector', 'metadata.name=' + pin['name'], '-o', 'json')['items']
                require(len(rows) == 1 and rows[0] == native
                        and body == {'apiVersion':'v1','kind':'DeleteOptions','preconditions':
                            {'uid':pin['uid'],'resourceVersion':native['metadata']['resourceVersion']}}
                        and native['metadata']['uid'] == pin['uid'],
                        'Application native UID/resourceVersion CAS changed before delete')
                state = controller.inspect(target)
                require(state['active_connections'] == 0 and state['endpoint_references'] == 0
                        and state['accepting'] is False and state['owner_id'] == before[0]['roundId'],
                        'Application consumers changed after native deletion CAS')
                require(authority() == before and datetime.now(timezone.utc) < deadline_at,
                        'Application cleanup authority changed before delete')
                route = '/api/v1/namespaces/' + commission.namespace + '/' + plural + '/' + pin['name']
                return controller.client._call_unfenced('delete', '--raw', route, '-f', '-', body=body)

    def removal_guard(row, *, deadline_at):
        """Release only committed capacity after this handoff removed both objects."""
        from hashlib import sha256
        from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
        require(deadline_at.tzinfo is not None and datetime.now(timezone.utc) < deadline_at
                and deadline_at <= datetime.now(timezone.utc) + timedelta(seconds=30),
                'Bounded application removal verification deadline required')
        with deadline_scope(NativeDeadline.at(deadline_at.timestamp())):
            sources_current()
            current = context.round_ledger.authority.read()
            run = current.get('roundId')
            with context.round_ledger.database.readonly_connection(snapshot=True) as db:
                raw = db.execute('SELECT snapshot,released FROM rounds WHERE round_id=?', (run,)).fetchone()
                producer = json.loads(raw[0]) if raw else {}
            handoff = producer.get('applicationHandoff', {})
            identity = handoff.get('identity', {})
            require(current.get('state') == 'releasing_current' and raw is not None and not raw[1]
                    and producer.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1'
                    and producer.get('generation') == 1 and producer.get('stage') != 'completed'
                    and identity.get('roundId') == run and identity.get('principalId') == current.get('principalId')
                    and handoff.get('paused') is False and handoff.get('phase') == 'results-saved',
                    'Exact application handoff required for capacity release')
            manifest = row['payload']['request']['manifest']
            target, kind = manifest['metadata']['name'], manifest['kind']
            instances = [i for i in controller.journal.scenario_instances(run) if i['instanceId'] == target]
            require(len(instances) == 1 and kind in {'Pod', 'Service'}, 'Exact removed application required')
            instance = instances[0]
            request = instance['request']
            slot, template = controller._slot(target)
            require(target == 'app-' + digest([run, instance['demandId']])[:40]
                    and request['scenarioRunId'] == run and request['slotId'] == instance['slotId']
                    and request['slotDigest'] == digest(controller.slots[instance['slotId']])
                    and request['profileDigest'] == digest(template)
                    and row['id'] == 'app-' + digest([target, kind])[:48]
                    and row['owner_kind'] == 'allocation'
                    and row['owner_ref'] == producer['allocationId'] == request['allocationId']
                    and row['operation_id'] == request['operationId']
                    and row['status'] == 'committed' and repository.deployment_claim(row['id']) == row,
                    'Application release committed parent identity changed')
            parent = controller.journal.target(target)
            commands = [c for _, c in controller.journal.commands()
                        if c.get('action') == 'remove'
                        and c.get('authority', {}).get('owner_id') == run
                        and c.get('authority', {}).get('operation_id') == identity['commandKey'] + ':remove'
                        and c.get('phase') == 'removed' and c.get('target_id') == target]
            require(parent['owner_id'] == run and parent.get('busy') is None
                    and parent['resources'] == [] and len(commands) == 1,
                    'Settled exact application removal command required')
            saved_run = controller.journal.scenario_run(run)
            saved, stopped = saved_run.get('saved', {}), saved_run.get('stopped', {})
            require(saved == handoff['receipts'].get('results-saved')
                    and saved.get('state') == 'saved' and saved.get('scenarioRunId') == run
                    and stopped.get('operationId') == identity['commandKey']
                    and stopped.get('evidence', {}).get('complete') is True
                    and stopped['evidence'].get('native_absent') is True,
                    'Application release requires durable stop and saved results')
            result = Path(saved['path'])
            require(result.is_file() and not result.is_symlink()
                    and sha256(result.read_bytes()).hexdigest() == saved['sha256'],
                    'Saved application result changed before release')
            for plural, field in (('pods', 'pod_name'), ('services', 'service_name')):
                native = controller.client.call('get', plural, '--field-selector',
                    'metadata.name=' + slot[field], '-o', 'json')
                require(not native.get('metadata', {}).get('continue') and native.get('items') == [],
                        'Both application resources must be absent before releasing capacity')
            state = controller.inspect(target)
            require(state['exists'] is False and state['active_connections'] == 0
                    and state['endpoint_references'] == 0,
                    'Application absence and zero consumers required for release')
            require(context.round_ledger.authority.read() == current
                    and controller.journal.scenario_run(run) == saved_run
                    and repository.deployment_claim(row['id']) == row
                    and datetime.now(timezone.utc) < deadline_at,
                    'Application release authority changed during readback')
    sources_current()
    controller.remove_dispatch = remove_dispatch
    return CityDeploymentExecutor(repository, context=commission.context, namespace=commission.namespace,
        writer_fence=fence, capacity_reader=capacity, final_guard=final_guard,
        artifact_admission=artifact, pre_admission_guard=pre_admission, removal_guard=removal_guard)
