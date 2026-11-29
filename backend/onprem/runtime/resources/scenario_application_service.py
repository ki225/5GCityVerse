from backend.onprem.core.time_codec import iso_datetime
import json
import time
from datetime import datetime, timedelta, timezone
from backend.onprem.core.errors import ActuationBlocked
from backend.onprem.domain.intents.contracts import compact_json_digest as digest
from pathlib import Path
from backend.onprem.storage.intents.applications import command_key
from backend.onprem.runtime.resources.application_readback import _name
from backend.onprem.runtime.resources.application_readback import (
    ApplicationNotSettled,
    unsent_scenario_application,
)


class ScenarioApplicationService:
    """Run-scoped orchestration over the existing application/traffic adapters.

    The allocation is an already authorized city allocation; this service never
    creates one, changes its ceilings, or touches registration/session APIs.
    Slots commission templates and addresses, not predeployed servers.
    """
    def __init__(self, controller, *, deployment_executor, central_site_id,
                 node_id, node_hostname, workspace, traffic_execution):
        self.controller, self.journal = controller, controller.journal
        self.deployment = deployment_executor
        self.central_site_id, self.node_id, self.node_hostname = central_site_id, node_id, node_hostname
        self.workspace, self.traffic = Path(workspace), traffic_execution
        for value in (central_site_id, node_id, node_hostname):
            _name(value)
        if not self.workspace.is_absolute() or self.workspace.is_symlink() or not self.workspace.is_dir():
            raise ValueError('Existing durable application results workspace required')
        if not all(callable(getattr(deployment_executor, method, None)) for method in
                   ('execute', 'reconcile', 'verify_removed')):
            raise ValueError('Existing shared capacity deployment executor required')
        catalog = deployment_executor.repository.site_catalog_reader()
        central = [key for key, site in catalog.get('sites', {}).items() if site.get('tier') == 'central']
        if central != [central_site_id] or catalog.get('bootstrap', {}).get('centralSiteId') != central_site_id:
            raise ValueError('Application placement must match the unique commissioned central')

    def prepare(self, *, scenario_run_id, demand_id, slot_id, operation_id,
                allocation_id, deadline_at):
        from datetime import datetime, timezone
        for value in (scenario_run_id, demand_id, operation_id, allocation_id):
            if not isinstance(value, str) or not value or len(value) > 256:
                raise ValueError('Explicit scenario application identity required')
        if deadline_at.tzinfo is None or datetime.now(timezone.utc) >= deadline_at:
            raise ActuationBlocked('Application preparation deadline expired')
        base, template = self.controller._slot(slot_id)
        if slot_id not in self.controller.slots or self.node_id not in base['node_ids']:
            raise ActuationBlocked('Commissioned central application slot required')
        instance = 'app-' + digest([scenario_run_id, demand_id])[:40]
        slot = dict(base, pod_name=instance, service_name=instance, endpoint_id=instance)
        request = dict(scenarioRunId=scenario_run_id, demandId=demand_id,
            operationId=operation_id, allocationId=allocation_id, slotId=slot_id,
            slotDigest=digest(base), profileDigest=digest(template), siteId=self.central_site_id,
            nodeId=self.node_id, nodeHostname=self.node_hostname)
        value = dict(schemaVersion='cityverse.scenario-application/v1', scenarioRunId=scenario_run_id,
            demandId=demand_id, instanceId=instance, slotId=slot_id, slot=slot,
            request=request, state='pending', endpoint=None, evidenceRefs=[], reason=None)
        try:
            value, fresh = self.journal.claim_scenario_instance(value)
        except ActuationBlocked as exc:
            if str(exc) != 'Scenario application slot is occupied':
                raise
            return dict(value, state='unmet', reason='commissioned-slot-occupied')
        try:
            if fresh:
                before = self.controller.inspect(instance)
                self.controller.deploy(instance, template_id=base['template_id'], node_id=self.node_id,
                    owner_id=scenario_run_id, operation_id=operation_id, expected_version=before['version'],
                    deployment_executor=self.deployment, allocation_id=allocation_id,
                    site_id=self.central_site_id, node_hostname=self.node_hostname, deadline_at=deadline_at)
            else:
                self._resume_unsent_deploy(value, deadline_at=deadline_at)
        except Exception as exc:
            cause = exc.__cause__ or exc
            capacity_failure = any(token in str(cause) for token in
                                   ('capacity exceeded', 'site cap exceeded', 'grant exceeded'))
            claim = self.deployment.repository.deployment_claim('app-' + digest([instance, 'Pod'])[:48])
            state = 'unmet' if capacity_failure and claim is None else 'unknown'
            import logging
            import traceback
            # Type names and code locations only: exception text can carry private deployment details.
            where = ' > '.join(f'{f.filename.rsplit("/", 1)[-1]}:{f.name}:{f.lineno}'
                               for f in traceback.extract_tb(cause.__traceback__)[-6:])
            logging.getLogger(__name__).warning('Scenario application prepare unsettled state=%s errorType=%s causeType=%s causeAt=%s',
                state, type(exc).__name__, type(cause).__name__, where)
            reason = ('capacity-insufficient' if state == 'unmet' else
                      'application-readiness-timeout' if isinstance(cause, ApplicationNotSettled) else
                      'prepare-requires-readback')
            return self.journal.update_scenario_instance(instance, state=state, reason=reason)
        return self.reconcile(instance_id=instance, deadline_at=deadline_at)

    def continue_after_verified_pod(self, *, instance_id, scenario_run_id, deadline_at):
        """Finish an application's never-admitted Service after exact Pod readback."""
        with self.deployment.writer_fence():
            rows = [r for r in self.journal.scenario_instances(scenario_run_id) if r['instanceId'] == instance_id]
            if len(rows) != 1 or rows[0]['state'] not in {'unknown', 'pending'}:
                return
            app = rows[0]
            if self.journal.scenario_run(scenario_run_id).get('stop'):
                return
            request, slot = app['request'], app['slot']
            repo = self.deployment.repository
            pod_id = 'app-' + digest([instance_id, 'Pod'])[:48]
            service_id = 'app-' + digest([instance_id, 'Service'])[:48]
            pod = repo.deployment_claim(pod_id)
            if pod is None:
                return
            service = repo.deployment_claim(service_id)
            if service is not None and service['status'] in {'dispatch_unknown', 'committed'}:
                return self.reconcile(instance_id=instance_id, deadline_at=deadline_at)
            if service is not None and service['status'] != 'held':
                raise ActuationBlocked('Original application Service claim is terminal')
            record = self.journal.target(instance_id)
            commands = [(key, command) for key, command in self.journal.commands() if key == record['busy']]
            if len(commands) != 1:
                raise ActuationBlocked('Application Pod lacks original deployment command')
            key, command = commands[0]
            authority = command['authority']
            if (command['target_id'] != instance_id or command['action'] != 'deploy'
                    or command['phase'] not in {'dispatching_pod', 'created_pod', 'dispatching_service', 'recovery_required'}
                    or (record['owner_id'], record['operation_id']) != (scenario_run_id, request['operationId'])
                    or (authority['owner_id'], authority['operation_id']) != (record['owner_id'], record['operation_id'])
                    or (pod['owner_kind'], pod['owner_ref'], pod['operation_id'], pod['site_id']) !=
                       ('allocation', request['allocationId'], request['operationId'], request['siteId'])
                    or service is not None and any(service[k] != pod[k] for k in
                        ('owner_kind', 'owner_ref', 'operation_id', 'site_id'))
                    or any(pin['kind'] != 'Pod' for pin in record['resources'] + command['resources'])
                    or self.controller.client.call('get', 'services', '--field-selector',
                        'metadata.name=' + slot['service_name'], '-o', 'json')['items']):
                raise ActuationBlocked('Exact original application Pod and unsent Service required')
            pod = self.deployment.reconcile(pod_id, deadline_at=deadline_at)
            pin = dict(kind='Pod', name=slot['pod_name'], uid=pod['payload']['pod_uid'],
                       owner_id=scenario_run_id, operation_id=request['operationId'])
            if any(saved != pin for saved in record['resources'] + command['resources']):
                raise ActuationBlocked('Application Pod incarnation differs from prior receipt')
            self.journal.advance(key, 'created_pod', resources=[pin])
            self.journal.update_scenario_instance(instance_id, state='pending', reason=None)
            self.controller.deploy(instance_id, template_id=slot['template_id'], node_id=request['nodeId'],
                deployment_executor=self.deployment, allocation_id=request['allocationId'],
                site_id=request['siteId'], node_hostname=request['nodeHostname'], deadline_at=deadline_at,
                _resume_key=key, _verified_pod=pin, **authority)
        return self.reconcile(instance_id=instance_id, deadline_at=deadline_at)

    def _resume_unsent_deploy(self, value, *, deadline_at):
        """Continue the same command only if the admission executor never owned a child."""
        from datetime import datetime, timezone
        instance, request = value['instanceId'], value['request']
        with self.deployment.writer_fence():
            if datetime.now(timezone.utc) >= deadline_at or self.journal.scenario_run(value['scenarioRunId']).get('stop'):
                return
            current, = [r for r in self.journal.scenario_instances(value['scenarioRunId']) if r['instanceId'] == instance]
            proof = unsent_scenario_application(current, journal=self.journal,
                repository=self.deployment.repository, client=self.controller.client)
            if proof is None:
                return
            key, authority, restored = proof
            slot = value['slot']
            if restored:
                self.journal.reopen_unsent_deploy(key, authority)
            self.journal.update_scenario_instance(instance, state='pending', reason=None)
            self.controller.deploy(instance, template_id=slot['template_id'], node_id=request['nodeId'],
                deployment_executor=self.deployment, allocation_id=request['allocationId'],
                site_id=request['siteId'], node_hostname=request['nodeHostname'], deadline_at=deadline_at,
                _resume_key=key, **authority)

    def reconcile(self, *, instance_id, deadline_at):
        rows = [r for r in self.journal.scenario_instances() if r['instanceId'] == instance_id]
        if len(rows) != 1:
            raise ActuationBlocked('Scenario application not owned')
        row = rows[0]
        if row['state'] in {'removed', 'unmet'}:
            return row
        try:
            for kind in ('Pod', 'Service'):
                claim_id = 'app-' + digest([instance_id, kind])[:48]
                claim = self.deployment.repository.deployment_claim(claim_id)
                if claim is None or claim['status'] not in {'dispatch_unknown', 'committed'}:
                    raise ActuationBlocked('Application dispatch incomplete; no automatic resend')
                self.deployment.reconcile(claim_id, deadline_at=deadline_at)
            self.controller.recover_pending()
            native = self.controller.inspect(instance_id)
            if native.get('owner_id') != row['scenarioRunId']:
                raise ActuationBlocked('Scenario application owner changed')
            ready = (native.get('exists') is True and native.get('ready') is True
                     and native.get('endpoint_verified') is True and not native.get('readback_pending'))
            return self.journal.update_scenario_instance(instance_id,
                state='ready' if ready else 'pending', endpoint=native,
                evidenceRefs=[digest(native)], reason=None if ready else 'native-readiness-pending')
        except Exception:
            return self.journal.update_scenario_instance(instance_id, state='unknown',
                reason='reconciliation-incomplete')

    async def stop_run(self, *, scenario_run_id, demand_ids, operation_id):
        """Uses the native traffic manager's exact city-demand stop and readback.

        `demand_ids` is every demand of the run (started, unmet or never
        started); the first is the round's drain-fence demand, which authorises
        the native stop. The native stop and readback are run-scoped: they
        quiesce every producer the round owns, so one proof covers all demands.
        The complete list is part of the durable stop identity, so a replay with
        a different demand set is refused and an interrupted stop is ONLY read
        back on another call. The caller must have installed its manual drain.
        """
        from datetime import datetime, timezone, timedelta
        demand_ids = list(dict.fromkeys(demand_ids))
        if not demand_ids:
            raise ActuationBlocked('Scenario stop requires at least one demand')
        fence = demand_ids[0]
        run = self.journal.scenario_run(scenario_run_id)
        stop = run.get('stop')
        if stop and (stop['operationId'], stop['demandId'], stop.get('demandIds')) != (operation_id, fence, demand_ids):
            raise ActuationBlocked('Scenario stop replay differs')
        first = stop is None
        if first:
            stop = dict(operationId=operation_id, demandId=fence, demandIds=demand_ids,
                deadlineAt=(datetime.now(timezone.utc) + timedelta(seconds=30)).isoformat())
            self.journal.record_scenario_stage(scenario_run_id, 'stop', stop)
        # Even completed receipts are revalidated; a historical empty census is
        # not permission to remove a newly acquired or foreign consumer.
        method = self.traffic.stop_city_demand if first else self.traffic.readback_city_demand
        proof = await method(scenario_run_id, fence, deadline_at=stop['deadlineAt'])
        if first and datetime.now(timezone.utc) > iso_datetime(stop['deadlineAt'], normalize_z=False):
            raise ActuationBlocked('Application stop exceeded thirty seconds; cleanup paused')
        if (proof.get('round_id') != scenario_run_id or proof.get('demand_id') != fence
                or proof.get('complete') is not True or proof.get('native_absent') is not True
                or not proof.get('evidence_ref')):
            raise ActuationBlocked('Complete owned native stop evidence required')
        receipt = dict(state='stopped', scenarioRunId=scenario_run_id, operationId=operation_id,
            demandIds=demand_ids, deadlineAt=stop['deadlineAt'], evidence=proof)
        if not run.get('stopped'):
            self.journal.record_scenario_stage(scenario_run_id, 'stopped', receipt)
        return receipt

    def save_results(self, *, scenario_run_id, results, diagnostics, network_evidence):
        """Immutable UTF-8 JSON, fsync and hash readback; no expiration policy."""
        import os
        from hashlib import sha256
        run = self.journal.scenario_run(scenario_run_id)
        if not run.get('stopped') or not isinstance(network_evidence, dict) or not network_evidence:
            raise ActuationBlocked('Stop and terminal network evidence required before saving')
        body = dict(schemaVersion='cityverse.scenario-application-results/v1', scenarioRunId=scenario_run_id,
            results=results, diagnostics=diagnostics, networkEvidence=network_evidence,
            stop=run['stopped'], applications=self.journal.scenario_instances(scenario_run_id))
        raw = json.dumps(body, sort_keys=True, separators=(',', ':'), allow_nan=False).encode('utf-8')
        result_id = sha256(raw).hexdigest()
        path = self.workspace / ('application-results-' + result_id + '.json')
        try:
            with path.open('xb') as stream:
                stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
        except FileExistsError:
            pass
        if path.is_symlink() or path.read_bytes() != raw:
            raise ActuationBlocked('Application result immutable readback failed')
        receipt = dict(state='saved', scenarioRunId=scenario_run_id, resultId=result_id,
            path=str(path), sha256=result_id, bytes=len(raw), expiresAt=None)
        self.journal.record_scenario_stage(scenario_run_id, 'saved', receipt)
        return receipt

    def verify_cleanup_run(self, *, scenario_run_id, deadline_at):
        """Fresh read-only completion census, including already removed rows."""
        from datetime import datetime, timezone
        from hashlib import sha256
        now = datetime.now(timezone.utc)
        if deadline_at.tzinfo is None or not now < deadline_at:
            raise ActuationBlocked('Cleanup verification deadline expired')
        saved = self.journal.scenario_run(scenario_run_id).get('saved')
        if not saved:
            raise ActuationBlocked('Saved results unavailable')
        path = Path(saved['path'])
        if path.parent != self.workspace or path.is_symlink() or sha256(path.read_bytes()).hexdigest() != saved['sha256']:
            raise ActuationBlocked('Saved result verification failed')
        rows = self.journal.scenario_instances(scenario_run_id)
        routes = self.controller.bindings.journal.bindings()
        leases = self.controller.bindings.journal.flow_leases()
        for row in rows:
            target = row['instanceId']
            if row['state'] != 'removed':
                raise ActuationBlocked('Application cleanup is not terminal')
            for plural, field in (('pods', 'pod_name'), ('services', 'service_name')):
                if self.controller.client.call('get', plural, '--field-selector',
                        'metadata.name=' + row['slot'][field], '-o', 'json')['items']:
                    raise ActuationBlocked('Removed application reappeared or absence unknown')
            if any(r['application_instance_id'] == target and r['accepting'] for r in routes):
                raise ActuationBlocked('Application consumer route remains active')
            if any(r.get('application_instance_id') == target for _, r in leases):
                raise ActuationBlocked('Application consumer lease remains active')
            for kind in ('Pod', 'Service'):
                claim = self.deployment.repository.deployment_claim('app-' + digest([target, kind])[:48])
                if claim is not None and claim['status'] != 'released':
                    raise ActuationBlocked('Application deployment authority remains unresolved')
        finished = datetime.now(timezone.utc)
        if not finished < deadline_at:
            raise ActuationBlocked('Cleanup verification deadline expired')
        identity = dict(scenarioRunId=scenario_run_id, instances=[r['instanceId'] for r in rows],
                        resultId=saved['resultId'], observedAt=now.isoformat(), validUntil=deadline_at.isoformat())
        return dict(identity, complete=True, nativeAbsent=True, consumersAbsent=True,
                    evidenceRefs=['application-cleanup-readback:' + digest(identity)])

    def _settle_unresolved(self, row, scenario_run_id):
        """Release an unresolved app's busy claim so the normal cleanup can remove it."""
        target = row['instanceId']
        proof = unsent_scenario_application(row, journal=self.journal,
            repository=self.deployment.repository, client=self.controller.client)
        if proof is not None:
            key, _, restored = proof
            if not restored:
                self.journal.advance(key, 'restored', finish=True)
            return self.journal.update_scenario_instance(target, state='unmet', reason='cleanup-unsent-application')
        self.controller.settle_unresolved_deploy(target, owner_id=scenario_run_id)
        return row

    def cleanup_run(self, *, scenario_run_id, operation_id, deadline_at):
        from hashlib import sha256
        run = self.journal.scenario_run(scenario_run_id)
        saved = run.get('saved')
        if not run.get('stopped') or not saved:
            raise ActuationBlocked('Verified durable results required before application cleanup')
        path = Path(saved['path'])
        if path.parent != self.workspace or path.is_symlink() or sha256(path.read_bytes()).hexdigest() != saved['sha256']:
            raise ActuationBlocked('Saved application results changed or missing')
        for row in self.journal.scenario_instances(scenario_run_id):
            if row['state'] == 'removed':
                continue
            target = row['instanceId']
            if row['state'] in {'unknown', 'pending'} or self.journal.target(target)['busy']:
                # Fix B: an unresolved app must not block releasing the run.
                row = self._settle_unresolved(row, scenario_run_id)
            if row['state'] == 'unmet':
                if any(self.deployment.repository.deployment_claim('app-' + digest([target, kind])[:48])
                       for kind in ('Pod', 'Service')):
                    raise ActuationBlocked('Unmet application has unresolved native capacity claims')
                for plural, field in (('pods', 'pod_name'), ('services', 'service_name')):
                    if self.controller.client.call('get', plural, '--field-selector',
                            'metadata.name=' + row['slot'][field], '-o', 'json')['items']:
                        raise ActuationBlocked('Unmet application native absence unproven')
                self.journal.update_scenario_instance(target, state='removed', reason=None)
                continue
            self.controller.recover_pending()
            state = self.controller.inspect(target)
            # Readiness is irrelevant to deletion (which is UID/RV fenced); only
            # an outstanding command claim is an unresolved dispatch.
            if state['owner_id'] != scenario_run_id or self.journal.target(target)['busy']:
                raise ActuationBlocked('Application ownership or outstanding dispatch unresolved')
            if state['exists'] is False:
                removed = [cmd for key, cmd in self.journal.commands()
                           if cmd['target_id'] == target and cmd['action'] == 'remove'
                           and cmd['phase'] == 'removed' and cmd['authority']['owner_id'] == scenario_run_id
                           and cmd['authority']['operation_id'] == operation_id + ':remove'
                           and key == command_key(target,'remove',cmd['authority'],{})
                           and cmd['before'].get('pod_uid') and cmd['before'].get('accepting') is False]
                if len(removed) != 1 or self.journal.target(target)['resources']:
                    raise ActuationBlocked('Absent receiver requires its original settled removal command')
            elif state['accepting']:
                self.controller.drain(target, owner_id=scenario_run_id,
                    operation_id=operation_id + ':drain', expected_version=state['version'])
                state = self.controller.inspect(target)
            # Native stop has already proved producer absence. Close only this
            # run's logical routes; flow leases still require their own release.
            routes = self.controller.bindings.journal.bindings()
            owned_routes = [b for b in routes if b['application_instance_id'] == target]
            if any(b['round_id'] != scenario_run_id or b['owner_id'] != scenario_run_id for b in owned_routes):
                raise ActuationBlocked('Foreign scenario application consumer blocks cleanup')
            for binding in owned_routes:
                if binding['accepting']:
                    if state['exists'] is False:
                        raise ActuationBlocked('Removed receiver still has an accepting route')
                    self.controller.bindings.drain(binding['binding_id'], scenario_run_id,
                        operation_id + ':route-drain', binding['version'])
            state = self.controller.inspect(target)
            if state['active_connections'] != 0 or state['endpoint_references'] != 0:
                raise ActuationBlocked('Application consumer census is not zero')
            if state['exists'] is not False:
                removal = self.controller.remove(target, owner_id=scenario_run_id,
                    operation_id=operation_id + ':remove', expected_version=state['version'], deadline_at=deadline_at)
                # Kubernetes acknowledges DELETE before termination grace ends.
                # Reconcile the original command using UID-fenced reads only.
                if removal.get('cleanup_pending'):
                    while datetime.now(timezone.utc) < deadline_at:
                        self.controller.recover_pending()
                        if self.journal.target(target).get('busy') is None:
                            break
                        time.sleep(.5)
            if self.controller.inspect(target)['exists'] is not False:
                raise ActuationBlocked('Application removal not confirmed')
            for kind in ('Service', 'Pod'):
                claim_id = 'app-' + digest([target, kind])[:48]
                claim = self.deployment.repository.deployment_claim(claim_id)
                if claim is None and kind == 'Service' and self.deployment.repository.deployment_claim(
                        'app-' + digest([target, 'Pod'])[:48]) is not None:
                    continue  # Service was never admitted (deployment stopped after the Pod); native absence is proven above.
                if claim is None:
                    raise ActuationBlocked('Application capacity ownership missing')
                if claim['status'] != 'released':
                    self.deployment.verify_removed(claim_id, deadline_at=min(
                        deadline_at, datetime.now(timezone.utc)+timedelta(seconds=30)))
            self.journal.update_scenario_instance(target, state='removed', reason=None)
        receipt = dict(state='removed', scenarioRunId=scenario_run_id, operationId=operation_id,
            resultId=saved['resultId'], instances=[r['instanceId'] for r in self.journal.scenario_instances(scenario_run_id)])
        self.journal.record_scenario_stage(scenario_run_id, 'cleaned', receipt)
        return receipt
