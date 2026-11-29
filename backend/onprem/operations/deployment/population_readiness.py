from __future__ import annotations

import json
import os
import subprocess
import time
from pathlib import Path
from backend.onprem.operations.deployment.source_staging import commissioned_resident_manager_revision


def readiness_maintenance_journal_cut(host, repository, plan, own_revision):
    """Exclude only the exact current revision in its actual authority DB."""
    from backend.onprem.storage.core.host_admission import journal_preparation_census
    from backend.onprem.core.struct_digest import digest
    from backend.onprem.domain.intents.bootstrap_continuation import require
    wanted=[r for r in plan['revisions'] if r['revisionId']==own_revision]
    require(len(wanted)==1,'Exact readiness revision identity required');wanted=wanted[0]
    paths=set(host['journalPaths'].values())|set(host.get('auxiliaryJournalPaths',{}).values())
    result={}
    for path in sorted(paths):
        census=journal_preparation_census(path)
        table=census['tables'].get('city_config_revisions')
        if table is not None and Path(path).resolve()==Path(repository.path).resolve():
            for row in (r for r in table['rows'] if r['id']==own_revision):
                request=json.loads(row['payload_json'])['request']
                require(row['claim_id']==wanted['claimId'] and row['status'] in {'held','dispatch_unknown','committed'}
                    and request==dict(plan_id=plan['planId'],before_manifest=wanted['beforeManifest'],
                        desired_manifest=wanted['desiredManifest'],expected_uid=wanted['expectedUid'],
                        expected_resource_version=wanted['expectedResourceVersion'],
                        claim_digest='sha256:'+digest(repository.deployment_claim(wanted['claimId']))),
                    'Readiness revision excluded row is not the exact current request')
            table['rows']=[r for r in table['rows'] if r['id']!=own_revision]
        result[path]=dict(identity=census['summary']['identity'],
            digest=digest(dict(schema=census['schema'],tables=census['tables'])))
    return result


def readiness_zero_resident_workloads(opening, closing):
    from backend.onprem.domain.intents.bootstrap_continuation import require
    def canonical(rows):
        require(not any(w['metadata']['name'].startswith('cv-ue-') or w.get('spec',{}).get('template',{}).get(
            'metadata',{}).get('annotations',{}).get('cityverse.io/ue-lifecycle-owner')=='resident-population'
            for w in rows),'Readiness maintenance resident controller exists')
        return sorted(rows,key=lambda w:(w['kind'],w['metadata']['namespace'],w['metadata']['name']))
    require(canonical(opening)==canonical(closing),'Readiness maintenance controller cut changed')


def readiness_roster_matches(inventory, commission):
    """Exact current compiled cohort; never a fixed historical 100-UE gate."""
    return (len(inventory['residents']) == commission.count > 0
        and {r['device_id']:(r['supi'],r['network_scope'],r['credential_group']) for r in inventory['residents']} ==
            {r.device_id:(r.supi,r.network_scope,r.credential_group) for r in commission.bindings})


def revise_staged_configs(plan_file, *, environ=None, apply=False, runner=subprocess.run):
    """Apply only an exact staged data-only plan through the existing CAS executor.

    Unknown dispatches use that executor's readback-only recovery; this command
    does not initialize schemas or change original CREATE claims.
    """
    from datetime import datetime, timedelta, timezone
    from backend.onprem.core.struct_digest import digest
    from backend.onprem.runtime.sources.bootstrap_configuration import (
        configured_commission,
        configured_deployment_sources,
        observation_document,
        configuration_file_snapshot,
    )
    from backend.onprem.orchestration.city_bootstrap.deployment_maintenance import continuation_config_revision_plan
    from backend.onprem.domain.intents.bootstrap_continuation import require
    from backend.onprem.storage.core.host_admission import HostAdmissionGate
    from backend.onprem.storage.city.allocation_repository import CityAllocationRepository
    from backend.onprem.storage.core.codec import row_dict
    from backend.onprem.runtime.resources.city_deployment_executor import CityDeploymentExecutor
    environment = dict(os.environ if environ is None else environ)
    commission = configured_commission(environment)
    require(commission is not None, 'Current commission required')
    configuration = configured_deployment_sources(environment, commission)
    require(configuration is not None, 'Current deployment sources required')
    root = configuration.read()
    host = observation_document(root['hostAdmissionPolicy'])
    gate = HostAdmissionGate(**root['hostAdmissionPolicy'])
    reference = {'path': str(plan_file)}
    plan = observation_document(reference)
    commission_ref = {'path': environment['CITYVERSE_BOOTSTRAP_COMMISSION_FILE']}
    require(plan['currentCommission'] == commission_ref, 'Config revision current source differs')
    scope = dict(commissionDigest=commission.digest, context=commission.context, namespace=commission.namespace)
    repository = CityAllocationRepository(host['journalPaths']['city-allocations'])
    captured = configuration_file_snapshot(root, reference, commission_ref)
    def claims():
        with repository.connect() as db:
            return [row_dict(row) for row in db.execute('SELECT * FROM city_deployment_claims ORDER BY id')]
    def verify_plan():
        from copy import deepcopy
        from backend.onprem.runtime.sources.bootstrap_configuration import deployment_plan
        from backend.onprem.orchestration.city_bootstrap.deployment_maintenance import continuation_operational_inputs
        from backend.onprem.domain.intents.bootstrap_continuation import validate_continuation_history
        require(configuration_file_snapshot(root, reference, commission_ref) == captured,
                'Config revision source changed')
        own_revisions = {row['revisionId'] for row in plan['revisions']}
        with repository.connect() as db:
            predecessors = [row_dict(row) for row in db.execute('SELECT * FROM city_config_revisions ORDER BY rowid')
                            if row['id'] not in own_revisions]
        _, _, creates, _ = deployment_plan(configuration)
        current_claims = claims()
        by_target = {row['target_key']: row for row in current_claims}
        rendered = {}
        for item, document in creates:
            key = '/'.join((commission.context, commission.namespace, item['kind'], item['name']))
            claim = by_target.get(key)
            if claim is None:
                continue
            expected = deepcopy(document)
            expected['metadata'].setdefault('labels', {}).update({
                'cityverse.io/deployment-claim': claim['id'], 'cityverse.io/deployment-owner': 'bootstrap'})
            if expected.get('kind') in {'Deployment','StatefulSet'}:
                expected['spec']['template'].setdefault('metadata', {}).setdefault('labels', {}).update({
                    'cityverse.io/deployment-claim': claim['id'], 'cityverse.io/deployment-owner': 'bootstrap'})
            rendered[claim['id']] = expected
        for row in plan['revisions']:
            if row['claimId'] not in rendered and row['beforeManifest'].get('kind') == 'Pod':
                rendered[row['claimId']] = commissioned_resident_manager_revision(commission, row['beforeManifest'])
        require(all(rendered.get(row['claimId']) == row['desiredManifest'] for row in plan['revisions']),
                'Staged config data differs from current configured render')
        from backend.onprem.storage.city.residents import ResidentPopulationRepository
        population = ResidentPopulationRepository(host['journalPaths']['resident-population'], initialize=False)
        binding = population.bootstrap_record()['binding']
        previous_document, _, _ = continuation_operational_inputs(plan['previousCommission'])
        history = population.bootstrap_continuation_history()
        validate_continuation_history(history)
        require(binding is not None and (previous_document['commissionDigest'] == binding['digest']
            or any(entry['document']['previousDigest'] == previous_document['commissionDigest']
                   and entry['document']['currentDigest'] == commission.digest
                   and entry['document']['currentBinding'] == binding for entry in history)),
            'Staged config historical commission differs from durable bootstrap lineage')
        return continuation_config_revision_plan(reference, previous_commission=plan['previousCommission'],
            current_commission=commission_ref, scope=scope, claims=current_claims, revision_rows=predecessors)
    maintenance_cut = {}
    def maintenance_journals(own_revision):
        return readiness_maintenance_journal_cut(host,repository,plan,own_revision)
    def guard(request):
        current_plan = verify_plan()
        row = next((row for row in current_plan['revisions'] if row['claimId'] in
                    {claim['id'] for claim in claims()}
                    and row['beforeManifest'] == request['before_manifest']), None)
        require(row is not None and request['plan_id'] == current_plan['planId']
            and request['desired_manifest'] == row['desiredManifest']
            and request['expected_uid'] == row['expectedUid']
            and request['expected_resource_version'] == row['expectedResourceVersion'],
            'Config revision exact request differs from staged plan')
        require(request['claim_digest']=='sha256:'+digest(repository.deployment_claim(row['claimId'])),
            'Revision original claim changed')
        existing=repository.config_revision(row['revisionId'])
        require(existing is None or existing['payload']['request']==request,
            'Revision pending request changed')
        if maintenance_cut:
            require(population_for_readiness().bootstrap_record() == maintenance_cut['record']
                and claims() == maintenance_cut['claims'] and
                maintenance_journals(maintenance_cut['ownRevision'])==maintenance_cut['journals'],
                'Readiness maintenance durable source changed')
    def population_for_readiness():
        from backend.onprem.storage.city.residents import ResidentPopulationRepository
        return ResidentPopulationRepository(host['journalPaths']['resident-population'], initialize=False)
    def readiness_native_guard(request, *, deadline_at):
        """No-UE maintenance evidence, not a full registration snapshot/grant."""
        from dataclasses import replace
        from backend.onprem.runtime.sources.bootstrap_configuration import configured_observation_sources
        from backend.onprem.runtime.sources.bootstrap_configuration import deployment_plan
        from backend.onprem.runtime.ue.kubernetes import KubeadmDriver, KubeadmReadKind
        from backend.onprem.runtime.ue.registration_evidence import RegistrationEvidenceReader
        from backend.onprem.domain.evidence.registration import (
            RegistrationEvidenceConfig,
            RegistrationSourceTarget,
            strict_json,
        )
        from backend.onprem.runtime.ue.registration_evidence import RegistrationEvidenceTransport
        from backend.onprem.domain.intents.config_revision import gnb_readiness_revision
        deadline_at=min(deadline_at,datetime.now(timezone.utc)+timedelta(milliseconds=commission.policy.observation_timeout_ms))
        require(gnb_readiness_revision(request['before_manifest'], request['desired_manifest']), 'Readiness maintenance scope differs')
        population = population_for_readiness();record = population.bootstrap_record();current_claims = claims()
        own_revision=next(r['revisionId'] for r in plan['revisions']
            if r['beforeManifest']==request['before_manifest'] and r['desiredManifest']==request['desired_manifest'])
        opening_journals=maintenance_journals(own_revision)
        require(record['currentBasis'] is None and not any(k.startswith('ue:') for k in record['commands'])
            and all(row['status'] == 'committed' and ':ue:' not in row['operation_id'] for row in current_claims),
            'Readiness maintenance requires no resident dispatch or unknown CREATE')
        inventory = population.bootstrap_adoption_inventory()
        require(readiness_roster_matches(inventory, commission),
            'Readiness maintenance roster differs')
        source = configured_observation_sources(environment, commission).read()['population']
        values = dict(source['configuration'])
        values['amf'] = RegistrationSourceTarget(**values['amf']);values['gnb'] = RegistrationSourceTarget(**values['gnb'])
        values['smfs'] = tuple(RegistrationSourceTarget(**v) for v in values['smfs']);config = RegistrationEvidenceConfig(**values)
        driver = KubeadmDriver(commission.context, commission.namespace, runner=transport)
        native = RegistrationEvidenceTransport(driver, config)
        monotonic_deadline = time.monotonic()+max(0,(deadline_at-datetime.now(timezone.utc)).total_seconds())
        def listing(kind):
            value = strict_json(native.run(KubeadmReadKind.METADATA,
                ['get',kind,'--chunk-size=0','-o','json'], deadline=monotonic_deadline))
            require(type(value.get('items')) is list and type(value.get('metadata')) is dict
                and not value['metadata'].get('continue') and value['metadata'].get('remainingItemCount',0) == 0,
                'Readiness maintenance complete workload list required')
            return value
        opening = listing('pods');replicasets = listing('replicasets')['items']
        require(not any(p['metadata']['name'].startswith('cv-ue-') or p['metadata'].get('annotations',{}).get(
            'cityverse.io/ue-lifecycle-owner') == 'resident-population' for p in opening['items']),
            'Readiness maintenance resident Pod exists')
        workloads = listing('deployments,statefulsets,daemonsets,jobs,cronjobs')['items']
        readiness_zero_resident_workloads(workloads,workloads)
        _,_,items,_ = deployment_plan(configuration);resolved={};roots={}
        by_target={r['target_key']:r for r in current_claims}
        for target in config.targets:
            component=source['sourceTargets'][target.logical_id]
            entries=[(i,m) for i,m in items if i['bootstrapTarget']==component and i['kind'] in {'Deployment','StatefulSet'}]
            require(len(entries)==1,'Unique readiness source controller required');item,manifest=entries[0]
            key='/'.join((commission.context,commission.namespace,item['kind'],item['name']));claim=by_target.get(key)
            require(claim is not None,'Readiness source committed claim missing')
            actual=executor._command(['get',item['kind'],item['name'],'-o','json'],deadline_at=deadline_at)
            candidates=([request['before_manifest'],request['desired_manifest']] if claim['id'] == next(
                r['claimId'] for r in plan['revisions'] if r['beforeManifest']==request['before_manifest'])
                else [repository.effective_deployment_manifest(claim['id'])])
            require(actual['metadata']['uid']==claim['payload']['pod_uid'] and not actual['metadata'].get('deletionTimestamp')
                and any(executor.matches_native(m,actual) for m in candidates), 'Readiness source controller drift')
            root_uid=actual['metadata']['uid'];parents={root_uid}|{r['metadata']['uid'] for r in replicasets if any(
                o.get('controller') is True and o.get('uid')==root_uid for o in r['metadata'].get('ownerReferences',[]))}
            pods=[p for p in opening['items'] if any(o.get('controller') is True and o.get('uid') in parents
                for o in p['metadata'].get('ownerReferences',[]))]
            require(len(pods)==1 and pods[0]['metadata'].get('labels',{}).get('cityverse.io/deployment-claim')==claim['id']
                and executor.matches_pod_spec(actual['spec']['template']['spec'],pods[0]['spec'],admitted=True),
                'Readiness source materialized template or owner differs')
            pair={}
            if target.role=='gnb':
                readers=[v for v in manifest['spec']['template']['spec']['containers'] if v['name']=='gnb-evidence']
                require(len(readers)==1,'Readiness source sidecar missing')
                pair=dict(read_container=readers[0]['name'],read_image=readers[0]['image'])
            resolved[target.logical_id]=replace(target,pod_name=pods[0]['metadata']['name'],**pair)
            roots[target.logical_id]=(item,actual['metadata']['uid'],actual['metadata']['resourceVersion'])
        config=replace(config,amf=resolved[config.amf.logical_id],gnb=resolved[config.gnb.logical_id],
            smfs=tuple(resolved[t.logical_id] for t in config.smfs))
        native=RegistrationEvidenceTransport(driver,config);reader=RegistrationEvidenceReader(driver,config,registration_profile=commission.registration)
        pods={p['metadata']['name']:p for p in opening['items']};identities={t.logical_id:native.identity(pods[t.pod_name],t) for t in config.targets}
        cuts=[];raw_cuts=[]
        for phase in ('opening','closing'):
            cut={};raw_cut={}
            for target in config.targets:
                value,_,_=native.read(target,deadline=monotonic_deadline,membership=target.role!='smf')
                raw_cut[target.logical_id]=value
                if target.role=='smf':
                    epoch,_,contexts=reader._smf(value);require(not contexts,'Readiness maintenance PDU exists');cut[target.logical_id]=[epoch,contexts]
                else:
                    projected,_=reader._membership(target,value);require(not projected['Members'],'Readiness maintenance UE membership exists')
                    # This maintenance read does not certify a full snapshot. A
                    # TCP health probe is the identified revision-only writer.
                    if target.role=='gnb':projected={k:v for k,v in projected.items() if k!='Revision'}
                    cut[target.logical_id]=projected
            cuts.append(cut)
            raw_cuts.append(raw_cut)
        closing=listing('pods');closed={p['metadata']['name']:p for p in closing['items']}
        readiness_zero_resident_workloads(workloads,listing('deployments,statefulsets,daemonsets,jobs,cronjobs')['items'])
        require(cuts[0]==cuts[1] and native.membership(pods)==native.membership(closed)
            and all(native.identity(closed[t.pod_name],t)==identities[t.logical_id] for t in config.targets),
            'Readiness maintenance source incarnation or membership changed')
        for item,uid,rv in roots.values():
            actual=executor._command(['get',item['kind'],item['name'],'-o','json'],deadline_at=deadline_at)
            require((actual['metadata']['uid'],actual['metadata']['resourceVersion'])==(uid,rv),'Readiness source changed during maintenance')
        require(datetime.now(timezone.utc)<deadline_at and population.bootstrap_record()==record and claims()==current_claims
            and maintenance_journals(own_revision)==opening_journals,'Readiness durable maintenance cut changed')
        maintenance_cut.update(record=record,claims=current_claims,ownRevision=own_revision,journals=opening_journals)
        evidence=dict(purpose='gnb-readiness-only-zero-resident-maintenance',cuts=cuts,rawCuts=raw_cuts,identities=identities,
            rosterDigest=inventory['rosterDigest'],completeRegistrationSnapshot=False)
        reference='sha256:'+digest(evidence)
        target=Path(plan_file).parent/('readiness-maintenance-'+str(time.time_ns())+'.json')
        fd=os.open(target,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
        with os.fdopen(fd,'w') as output:json.dump(evidence,output,sort_keys=True)
        return reference
    def transport(argv, **kwargs):
        child_environment = dict(os.environ)
        if environment.get('KUBECONFIG'):
            child_environment['KUBECONFIG'] = environment['KUBECONFIG']
        return runner(argv, env=child_environment, **kwargs)
    def deny(*args, **kwargs):
        raise ValueError('Config revision cannot create resources or reserve capacity')
    executor = CityDeploymentExecutor(repository, context=commission.context, namespace=commission.namespace,
        capacity_reader=deny, writer_fence=gate.enter, final_guard=deny, artifact_admission=deny,
        runner=transport, config_revision_guard=guard, readiness_revision_guard=readiness_native_guard)
    report = dict(status='validated' if not apply else 'revising', applied=bool(apply),
                  completed=[], nativeCreateActions=0, originalClaimsUnchanged=True)
    with gate.enter():
        verify_plan()
        originals = {row['id']: digest(row) for row in claims()}
        for row in plan['revisions']:
            deadline = datetime.now(timezone.utc) + timedelta(
                milliseconds=root['infrastructureResourceTimeoutMilliseconds'])
            existing = repository.config_revision(row['revisionId'])
            if not apply:
                from backend.onprem.domain.intents.config_revision import gnb_readiness_revision
                if gnb_readiness_revision(row['beforeManifest'],row['desiredManifest']):
                    readiness_native_guard(dict(before_manifest=row['beforeManifest'],desired_manifest=row['desiredManifest']),
                        deadline_at=deadline)
                actual = executor._command(['get', row['beforeManifest']['kind'], row['beforeManifest']['metadata']['name'],
                                            '-o', 'json'], deadline_at=deadline)
                from backend.onprem.domain.intents.config_revision import adopted_config_revision
                adopted = adopted_config_revision(row['beforeManifest'], row['desiredManifest'])
                expected = row['desiredManifest'] if adopted or existing and existing['status'] == 'committed' else row['beforeManifest']
                require(executor.matches_native(expected, actual)
                    and actual['metadata']['uid'] == row['expectedUid'],
                    'Config revision dry-run native content or identity differs')
                if existing is None:
                    require(actual['metadata']['resourceVersion'] == row['expectedResourceVersion'],
                            'Config revision dry-run resourceVersion differs')
                report['completed'].append(dict(id=row['revisionId'], state=existing['status'] if existing else 'unsent'))
                continue
            result = executor.revise_config(revision_id=row['revisionId'], claim_id=row['claimId'],
                plan_id=plan['planId'], before_manifest=row['beforeManifest'], desired_manifest=row['desiredManifest'],
                expected_uid=row['expectedUid'], expected_resource_version=row['expectedResourceVersion'],
                deadline_at=deadline)
            require(result['status'] == 'committed', 'Config revision remains unresolved')
            report['completed'].append(dict(id=row['revisionId'], state=result['status']))
        require({row['id']: digest(row) for row in claims()} == originals,
                'Original deployment claims changed during configuration revision')
        verify_plan()
    if apply:
        report['status'] = 'committed'
    return report
