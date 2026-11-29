"""Stage commissioned source configuration for a bootstrap continuation."""
from __future__ import annotations
import hashlib
import json
import os
import subprocess
import time
from pathlib import Path


def continuation_staging_phase(seed, current_binding):
    """Transition staging or same-binding maintenance, never a phase mutation."""
    from backend.onprem.domain.intents.bootstrap_continuation import resident_profile_transition
    if seed['bootstrap_phase'] == 'infrastructure':
        return True
    if seed['bootstrap_phase'] not in {'bound', 'full'} or not seed['bootstrap_binding']:
        return False
    previous, current = json.loads(seed['bootstrap_binding']), json.loads(json.dumps(current_binding))
    return previous == current or resident_profile_transition(previous, current)


def commissioned_resident_manager_revision(commission, manifest):
    from backend.onprem.domain.intents.config_revision import resident_manager_image_revision
    profile = commission.city.profile(commission.city.definition.ues.identity_profile_ref, 'identity')
    if profile.resident_pod is None:
        return None
    return resident_manager_image_revision(manifest, profile.resident_pod.traffic_manager_image)


def stage_continuation(*, previous_commission, output_directory, environ=None, runner=subprocess.run,
                       bootstrap_phase='core-infrastructure'):
    """Produce a new continuation/config-diff artifact; never send native writes.

    Current sources must already satisfy the normal path-only compiler/render
    contract. Historical references are audit data only. No old operator helper,
    database initialization, host enrollment or CREATE is invoked here.
    """
    from copy import deepcopy
    from backend.onprem.core.struct_digest import digest
    from backend.onprem.domain.city.population import canonical
    from backend.onprem.storage.core.codec import row_dict
    from backend.onprem.storage.core.connection import open_db
    from backend.onprem.runtime.sources.bootstrap_configuration import (
        configured_commission,
        configured_deployment_sources,
        observation_document,
    )
    from backend.onprem.runtime.sources.bootstrap_configuration import (
        deployment_plan,
        deployment_parent_bindings,
        continuation_manifest_equal,
    )
    from backend.onprem.orchestration.city_bootstrap.deployment_maintenance import (
        continuation_input_pins,
        continuation_operational_inputs,
        continuation_operational_revision,
    )
    from backend.onprem.domain.intents.config_revision import config_revision_lineage
    from backend.onprem.domain.intents.bootstrap_continuation import BootstrapContinuation, require
    environment = dict(os.environ if environ is None else environ)
    current = configured_commission(environment)
    require(current is not None, 'Current commission required')
    configuration = configured_deployment_sources(environment, current)
    require(configuration is not None, 'Current deployment sources required')
    require(bootstrap_phase in {'core-infrastructure', 'full'}, 'Unknown bootstrap phase')
    output = Path(output_directory)
    require(output.is_absolute() and not output.exists(), 'New absolute output directory required')
    output.mkdir(mode=0o700)
    def save(name, value):
        path = output / name
        with path.open('x', encoding='utf-8') as stream:
            json.dump(value, stream, sort_keys=True, separators=(',', ':'))
        path.chmod(0o600)
        return {'path': str(path)}
    selected_root = configuration.read()
    selected_root.pop('bootstrapContinuation', None)
    selected_root['bootstrapPhase'] = bootstrap_phase
    from backend.onprem.runtime.sources.bootstrap_configuration import DeploymentSourcesConfiguration
    selected_ref = save('deployment-sources-input.json', selected_root)
    configuration = DeploymentSourcesConfiguration(path=selected_ref['path'], commission=current)
    root, _, creates, _ = deployment_plan(configuration)
    policy = observation_document(root['hostAdmissionPolicy'])
    def read(role, query):
        path = Path(policy['journalPaths'][role])
        require(path.is_absolute() and path.is_file() and not path.is_symlink(), 'Existing journal required')
        with open_db(path, mode='ro', row=True) as db:
            return [dict(row) for row in db.execute(query)]
    seed = read('resident-population', 'SELECT * FROM city_population_seed WHERE singleton=1')
    require(len(seed) == 1 and continuation_staging_phase(seed[0], current.binding),
            'Existing bootstrap phase or resident profile transition is incompatible')
    seed = seed[0]
    previous = json.loads(seed['bootstrap_binding'])
    commands = json.loads(seed['bootstrap_commands'])
    history = json.loads(seed['bootstrap_continuations'])
    execution = history[0]['document']['executionDigest'] if history else previous['digest']
    population = read('resident-population', 'SELECT * FROM city_population_meta WHERE singleton=1')[0]
    values = {row['device_id']: row['value'] for row in
              read('resident-population', 'SELECT device_id,value FROM city_residents')}
    claims = [row_dict(row) for row in read('city-allocations', 'SELECT * FROM city_deployment_claims ORDER BY id')]
    require(bool(claims) and all(row['status'] == 'committed' for row in claims),
            'Unresolved deployment claims require reconciliation before staging')
    revision_rows = [row_dict(row) for row in read('city-allocations', 'SELECT * FROM city_config_revisions ORDER BY rowid')]
    require(all(row['status'] == 'committed' for row in revision_rows),
            'Unresolved configuration revision requires reconciliation')
    def native(args):
        from datetime import datetime, timedelta, timezone
        from backend.onprem.runtime.resources.city_deployment_executor import CityDeploymentExecutor
        def deny(*args, **kwargs):
            raise ValueError('Staging permits native GET only')
        def transport(argv, **kwargs):
            child_environment = dict(os.environ)
            if environment.get('KUBECONFIG'):
                child_environment['KUBECONFIG'] = environment['KUBECONFIG']
            return runner(argv, env=child_environment, **kwargs)
        reader = CityDeploymentExecutor(None, context=current.context, namespace=current.namespace,
            capacity_reader=deny, writer_fence=deny, final_guard=deny,
            artifact_admission=deny, runner=transport)
        if args[:2] == ['-n', current.namespace]:
            args = args[2:]
        require(args and args[0] == 'get', 'Staging permits native GET only')
        return reader._command(args, deadline_at=datetime.now(timezone.utc) + timedelta(seconds=10))
    nodes = native(['get', 'nodes', '-o', 'json'])['items']
    node_uids = {row['payload']['request']['node_uid'] for row in claims}
    require(len(node_uids) == 1 and sum(n['metadata']['uid'] in node_uids for n in nodes) == 1,
            'Existing deployment host identity differs')
    scope = dict(context=current.context, namespace=current.namespace, nodeUid=next(iter(node_uids)),
        clusterUid=native(['get', 'namespace', 'kube-system', '-o', 'json'])['metadata']['uid'],
        namespaceUid=native(['get', 'namespace', current.namespace, '-o', 'json'])['metadata']['uid'])
    parents = deployment_parent_bindings(configuration)
    bridges = {parent: dict(previous={k: commands[parent][k] for k in
        ('deploymentPlanSha256', 'renderedManifestSha256')} if parent in commands else None,
        current=pin, previousCommandDigest=digest(commands[parent]) if parent in commands else None,
        preservedClaimIds=sorted(row['id'] for row in claims if row['operation_id'] == execution + ':' + parent),
        unsentChildren=[]) for parent, pin in parents.items()}
    by_target = {row['target_key']: row for row in claims}
    effective = config_revision_lineage(claims, revision_rows)
    covered, revisions = set(), []
    for item, manifest in creates:
        parent = item['bootstrapKind'] + ':' + item['bootstrapTarget']
        operation = execution + ':' + parent
        identifier = 'bootstrap-' + hashlib.sha256((operation + ':' + item['kind'] + ':' + item['name']).encode()).hexdigest()[:40]
        target = '/'.join((current.context, current.namespace, item['kind'], item['name']))
        expected = deepcopy(manifest)
        labels = {'cityverse.io/deployment-claim': identifier, 'cityverse.io/deployment-owner': 'bootstrap'}
        expected['metadata'].setdefault('labels', {}).update(labels)
        if item['kind'] in {'Deployment', 'StatefulSet'}:
            expected['spec']['template'].setdefault('metadata', {}).setdefault('labels', {}).update(labels)
        old = by_target.get(target)
        if old is None:
            bridges[parent]['unsentChildren'].append(dict(kind=item['kind'], name=item['name'],
                targetKey=target, requestDigest='sha256:' + digest(expected)))
            continue
        covered.add(old['id'])
        require(old['id'] == identifier and old['site_id'] == item['siteId'],
                'Existing deployment operation identity or placement differs')
        before = effective.get(old['id'], old['payload']['request']['manifest'])
        observed = native(['-n', current.namespace, 'get', item['kind'], item['name'], '-o', 'json'])
        from backend.onprem.runtime.resources.city_deployment_executor import CityDeploymentExecutor
        from backend.onprem.domain.intents.config_revision import adopted_config_revision
        scope_readback = (adopted_config_revision(before, expected)
                          and CityDeploymentExecutor.matches_native(expected, observed))
        require((CityDeploymentExecutor.matches_native(before, observed) or scope_readback)
            and observed['metadata']['uid'] == old['payload']['pod_uid']
            and (before.get('kind') != 'ConfigMap' or all(observed.get(key) == before.get(key)
                 for key in ('data', 'binaryData'))), 'Existing deployment readback differs: ' + target)
        if not continuation_manifest_equal(before, expected):
            def difference_paths(left, right, path=''):
                if isinstance(left, dict) and isinstance(right, dict):
                    return [entry for key in sorted(set(left) | set(right)) for entry in
                            ([path+'/'+key] if key not in left or key not in right else
                             difference_paths(left[key], right[key], path+'/'+key))]
                if isinstance(left, list) and isinstance(right, list) and len(left) == len(right):
                    return [entry for index, (a, b) in enumerate(zip(left, right))
                            for entry in difference_paths(a, b, path+'/'+str(index))]
                return [] if left == right else [path or '/']
            from backend.onprem.domain.intents.config_revision import gnb_readiness_revision
            readiness = (item['bootstrapKind'] == 'ran'
                and gnb_readiness_revision(before, expected))
            require(readiness or scope_readback or (before.get('kind') == expected.get('kind') == 'ConfigMap'
                and {k:v for k,v in before.items() if k not in {'data','binaryData'}} ==
                    {k:v for k,v in expected.items() if k not in {'data','binaryData'}}),
                'Existing non-config deployment changes require separate reconciliation: '
                + target + ' differences=' + ','.join(difference_paths(before, expected)))
            revisions.append(dict(claimId=old['id'], beforeManifest=before, desiredManifest=expected,
                expectedUid=observed['metadata']['uid'], expectedResourceVersion=observed['metadata']['resourceVersion']))
    from backend.onprem.domain.intents.bootstrap_continuation import resident_profile_transition
    if resident_profile_transition(previous, json.loads(json.dumps(current.binding))):
        for row in claims:
            if not row['operation_id'].startswith(execution + ':ue:'):
                continue
            pod = effective[row['id']]
            require(pod['kind'] == 'Pod', 'Resident claim is not a Pod')
            observed = native(['-n', current.namespace, 'get', 'pod', pod['metadata']['name'], '-o', 'json'])
            require(observed['metadata']['uid'] == row['payload']['pod_uid']
                    and not observed['metadata'].get('deletionTimestamp'), 'Preserved resident Pod identity differs')
            if not CityDeploymentExecutor.matches_native(pod, observed):
                desired = commissioned_resident_manager_revision(current, pod)
                require(desired is not None and CityDeploymentExecutor.matches_native(desired, observed),
                        'Preserved resident Pod manifest differs')
                revisions.append(dict(claimId=row['id'], beforeManifest=pod, desiredManifest=desired,
                    expectedUid=observed['metadata']['uid'], expectedResourceVersion=observed['metadata']['resourceVersion']))
            covered.add(row['id'])
    require(covered == set(row['id'] for row in claims), 'Current plan omits preserved deployment claims')
    old_doc, before_inputs, _ = continuation_operational_inputs({'path': str(previous_commission)})
    require(old_doc['commissionDigest'] == previous['digest'], 'Historical commission is not the active binding')
    current_ref = {'path': environment['CITYVERSE_BOOTSTRAP_COMMISSION_FILE']}
    _, after_inputs, _ = continuation_operational_inputs(current_ref, current=True)
    if previous['digest'] == current.digest:
        # A compiler-derived operational repair does not invent a new authority
        # or reserialize the immutable continuation which already owns CREATEs.
        from backend.onprem.domain.intents.bootstrap_continuation import validate_continuation_history
        from backend.onprem.domain.city.bootstrap import BootstrapExecution
        from backend.onprem.domain.intents.config_revision import gnb_readiness_revision
        latest = validate_continuation_history(history)
        require(latest is not None and latest['currentBinding'] == previous,
                'Same-authority repair requires exact active continuation history')
        BootstrapExecution.from_history(BootstrapContinuation.from_document(latest,
            expected_digest=history[-1]['approvalDigest']), history, previous, claims, now=time.time())
        require(previous == json.loads(json.dumps(current.binding)) and before_inputs == after_inputs,
                'Same-authority readiness repair changes commissioned inputs')
        require(bool(revisions) and all(gnb_readiness_revision(row['beforeManifest'], row['desiredManifest'])
                for row in revisions), 'Same-authority repair requires readiness-only revisions')
        plan = dict(schemaVersion='cityverse.bootstrap-config-revisions/v1',
            previousCommission={'path': str(previous_commission)}, currentCommission=current_ref,
            scope=dict(commissionDigest=current.digest, context=current.context, namespace=current.namespace), revisions=revisions)
        plan['planId'] = 'sha256:' + digest(plan)
        for row in revisions:
            row['revisionId'] = 'cm-revision-' + digest([plan['planId'], row['claimId']])[:40]
        return dict(status='configuration-revisions-required', nativeWrites=False, journalWrites=False,
            preservedClaims=len(claims), residents=len(values), bootstrapPhase=bootstrap_phase,
            configRevisionPlan=save('config-revisions.json', plan))
    document = dict(schemaVersion='cityverse.bootstrap-continuation/v2', previousDigest=previous['digest'],
        currentDigest=current.digest, executionDigest=execution, previousBinding=previous,
        currentBinding=json.loads(json.dumps(current.binding)), expectedCommands=commands,
        preservedClaims=[dict(id=row['id'], claimDigest=digest(row)) for row in claims],
        scope=scope, parentPlans=bridges, rosterDigest=hashlib.sha256(canonical(values).encode()).hexdigest(),
        expectedRevisions=dict(populationRevision=population['population_revision'],
            allocationRevision=population['allocation_revision'], bindingRevision=seed['bootstrap_binding_revision']),
        sourcePins=continuation_input_pins(configuration, commission_file=current_ref['path']),
        configRevisionPins=[dict(id=row['id'], claimId=row['claim_id'], revisionDigest=digest(row)) for row in revision_rows],
        operationalRevision=dict(previousCommission={'path': str(previous_commission)}, currentCommission=current_ref,
            deltaDigest=digest(dict(before=before_inputs, after=after_inputs))))
    continuation_operational_revision(document, current)
    proof = BootstrapContinuation.from_document(document, expected_digest=digest(document))
    proof.inspect(previous_binding=previous, current_binding=document['currentBinding'], execution_digest=execution,
        commands=commands, claims=claims, scope=scope, roster_digest=document['rosterDigest'],
        revisions=document['expectedRevisions'], now=time.time(), history=history)
    result = dict(status='configuration-revisions-required' if revisions else 'staged',
                  nativeWrites=False, journalWrites=False, preservedClaims=len(claims), residents=len(values),
                  bootstrapPhase=bootstrap_phase)
    if revisions:
        plan = dict(schemaVersion='cityverse.bootstrap-config-revisions/v1',
            previousCommission={'path': str(previous_commission)}, currentCommission=current_ref,
            scope=dict(commissionDigest=current.digest, context=current.context, namespace=current.namespace), revisions=revisions)
        plan['planId'] = 'sha256:' + digest(plan)
        for row in revisions:
            row['revisionId'] = 'cm-revision-' + digest([plan['planId'], row['claimId']])[:40]
        result['configRevisionPlan'] = save('config-revisions.json', plan)
        # Draft only: normal runtime must not consume a bridge before the
        # required data revisions have committed and been read back.
        result['draftContinuation'] = save('continuation-draft.json', document)
    else:
        root['bootstrapContinuation'] = save('continuation.json', document)
        result['deploymentSources'] = save('deployment-sources.json', root)
        keys = {'CITYVERSE_BOOTSTRAP_COMMISSION_FILE', 'CITYVERSE_OBSERVATION_SOURCES_FILE',
                'CITYVERSE_CITY_INPUTS_FILE', 'CITYVERSE_HOST_ADMISSION_POLICY_FILE',
                'CITYVERSE_LOCAL_STATE_FILE', 'CITYVERSE_ONPREM_UE_STATE_FILE', 'KUBECONFIG'}
        selected_environment = {key: value for key, value in environment.items() if key in keys}
        selected_environment['CITYVERSE_DEPLOYMENT_SOURCES_FILE'] = result['deploymentSources']['path']
        selected_environment['CITYVERSE_HOST_ADMISSION_POLICY_FILE'] = root['hostAdmissionPolicy']['path']
        selected_environment['CITYVERSE_OBSERVATION_SOURCES_FILE'] = root['observationSources']['path']
        result['environment'] = save('environment.json', selected_environment)
    return result

import re


def normalize_artifact_policy(value):
    """Retire only the identified manual-approval fields, not unknown schema."""
    from copy import deepcopy
    from backend.onprem.domain.intents.bootstrap_continuation import require
    required = {'schemaVersion', 'commissionDigest', 'nativePair'}
    require(type(value) is dict and required <= set(value)
        and not set(value) - required - {'ueArtifact', 'authorizedImages', 'validFrom', 'validUntil'}
        and value['schemaVersion'] == 'cityverse.deployment-artifacts/v1',
        'Unsupported artifact policy metadata')
    pair = value['nativePair']
    pair_fields = {'image', 'artifactDirectory'}
    require(type(pair) is dict and pair_fields <= set(pair)
        and not set(pair) - pair_fields - {'receiptSha256', 'testsSha256'},
        'Unsupported native pair artifact metadata')
    result = dict(schemaVersion=value['schemaVersion'], commissionDigest=value['commissionDigest'],
                  nativePair={key: deepcopy(pair[key]) for key in pair_fields})
    if 'ueArtifact' in value:
        ue = value['ueArtifact']
        require(type(ue) is dict and set(ue) == pair_fields, 'Exact independent UE artifact required')
        result['ueArtifact'] = deepcopy(ue)
    return result


def repair_runtime_absence_reference(*, apply=False, environ=None, kubelet_config_path=None):
    """Correct only an active path-only policy's stale host-policy reference."""
    import tempfile
    from backend.onprem.runtime.sources.bootstrap_configuration import (
        configured_commission,
        configured_deployment_sources,
    )
    from backend.onprem.domain.intents.bootstrap_continuation import require
    from backend.onprem.storage.core.connection import controller_fence
    from backend.onprem.storage.core.host_admission import HostAdmissionGate
    from backend.onprem.storage.core.private_files import private_document
    from backend.onprem.runtime.resources.city_inventory import LocalRuntimeAbsenceSource
    environment = os.environ if environ is None else environ
    commission = configured_commission(environment)
    require(commission is not None, 'Current commission required')
    configuration = configured_deployment_sources(environment, commission)
    require(configuration is not None, 'Current deployment sources required')
    root = configuration.read()
    reference = root.get('runtimeAbsence')
    require(type(reference) is dict and set(reference) == {'path'}, 'Active path-only runtime policy required')
    path = Path(reference['path'])
    gate = HostAdmissionGate(root['hostAdmissionPolicy']['path'])
    host = gate._policy()
    require(environment.get('CITYVERSE_HOST_ADMISSION_POLICY_FILE') == gate.path,
            'Runtime repair host policy differs from current environment')
    with controller_fence(Path(host['journalPaths']['runtime-generations'])), gate.enter():
        value, _ = private_document(path)
        original = path.read_bytes()
        require(all(value.get(key) == host[key] for key in ('commissionDigest','context','namespace')),
                'Runtime repair cannot change policy scope')
        desired = dict(value, hostAdmissionPolicyPath=gate.path)
        if kubelet_config_path is not None:
            desired['kubeletConfig'] = {'path': str(kubelet_config_path)}
        with tempfile.TemporaryDirectory(prefix='runtime-reference-', dir=path.parent) as temporary:
            staged = Path(temporary)/'policy.json'
            with staged.open('x', encoding='utf8') as stream:
                json.dump(desired, stream, sort_keys=True, separators=(',', ':'))
                stream.flush(); os.fsync(stream.fileno())
            staged.chmod(0o600)
            # Use the real strict production parser; no alias/fallback added.
            candidate = LocalRuntimeAbsenceSource(staged, host_gate=gate)
            if kubelet_config_path is not None:
                from datetime import datetime, timedelta, timezone
                # Confirms the host kubelet actually names this exact file,
                # socket, executable and hostname; no guessed path is saved.
                candidate.current_identity(deadline_at=datetime.now(timezone.utc)+timedelta(seconds=10))
            report = dict(status='validated', applied=False, nativeWrites=False, journalWrites=False,
                          changed=value != desired, runtimePolicyPath=str(path))
            if apply and value != desired:
                require(configuration.read() == root and gate._policy() == host and path.read_bytes() == original,
                        'Runtime reference source changed before save')
                backup = path.with_name(path.name+'.before-reference-'+str(time.time_ns()))
                with backup.open('xb') as stream:
                    stream.write(original); stream.flush(); os.fsync(stream.fileno())
                backup.chmod(0o600)
                descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(descriptor)
                    os.replace(staged, path)
                    os.fsync(descriptor)
                finally:
                    os.close(descriptor)
                LocalRuntimeAbsenceSource(path, host_gate=gate)
                report.update(status='repaired', applied=True, backup=str(backup))
            return report


def stage_normalized_source_metadata(*, previous_commission, output_directory, environ=None,
                                     runner=subprocess.run):
    """Create new source files and a fresh lineage document, never reenroll/write DBs."""
    from backend.onprem.runtime.sources.bootstrap_configuration import (
        configured_commission,
        configured_deployment_sources,
        observation_document,
        DeploymentSourcesConfiguration,
    )
    from backend.onprem.runtime.sources.bootstrap_configuration import (
        deployment_plan,
        deployment_artifact_policy,
    )
    from backend.onprem.domain.intents.bootstrap_continuation import require
    environment = dict(os.environ if environ is None else environ)
    commission = configured_commission(environment)
    require(commission is not None, 'Current commission required')
    configuration = configured_deployment_sources(environment, commission)
    require(configuration is not None, 'Current deployment sources required')
    root = configuration.read()
    artifact = normalize_artifact_policy(observation_document(root['artifactPolicy']))
    output = Path(output_directory)
    require(output.is_absolute() and not output.exists(), 'New absolute output directory required')
    output.mkdir(mode=0o700)
    def save(name, value):
        path = output / name
        with path.open('x', encoding='utf-8') as stream:
            json.dump(value, stream, sort_keys=True, separators=(',', ':'))
        path.chmod(0o600)
        return {'path': str(path)}
    root['artifactPolicy'] = save('artifact-policy.json', artifact)
    root.pop('bootstrapContinuation', None)
    root['bootstrapPhase'] = 'core-infrastructure'
    reference = save('deployment-sources-input.json', root)
    selected = dict(environment, CITYVERSE_DEPLOYMENT_SOURCES_FILE=reference['path'])
    current = DeploymentSourcesConfiguration(path=reference['path'], commission=commission)
    _, _, creates, _ = deployment_plan(current)
    deployment_artifact_policy(current, [manifest for _, manifest in creates])
    result = stage_continuation(previous_commission=previous_commission,
        output_directory=output/'continuation', environ=selected, runner=runner,
        bootstrap_phase='core-infrastructure')
    result['metadataNormalization'] = 'native-pair-manual-approvals-removed'
    return result


def stage_source_configuration(*, current_city_inputs, commission_template,
                               deployment_sources_template, chart_directory,
                               output_directory, runner=subprocess.run, fresh_sources=None):
    """Compile/render a new path-only source tree, without activating it.

    The selected city input is explicit: a zero-UE example cannot silently
    replace a resident city. Original source documents and journals are never
    rewritten. Historical digest fields are checked only while importing bytes.
    """
    from copy import deepcopy
    import yaml
    from infrastructure.onprem.city_compiler.authority import recompile
    from infrastructure.onprem.city_compiler.input import load_city, load
    from infrastructure.onprem.city_compiler.__main__ import merge
    from infrastructure.onprem.city_compiler.admission import rendered_observation_mapping
    from backend.onprem.runtime.sources.bootstrap_configuration import (
        observation_file,
        compile_commission,
        DeploymentSourcesConfiguration,
    )
    from backend.onprem.runtime.sources.bootstrap_configuration import deployment_plan
    from backend.onprem.domain.intents.bootstrap_continuation import require
    output = Path(output_directory)
    require(output.is_absolute() and not output.exists(), 'New absolute output directory required')
    compiled, inputs = recompile(str(current_city_inputs))
    definition, records, runtime = load_city(inputs['cityInput'])
    base = load(inputs['baseValues'])
    for overlay in inputs['overlays']:
        base = merge(base, load(overlay))
    base['bootstrap']['upf'] = load(inputs['upfProfile'])
    def historical(reference):
        require(type(reference) is dict and set(reference) in
                ({'path'}, {'path', 'sha256'}), 'Historical input reference invalid')
        raw = observation_file({'path': reference['path']})
        if 'sha256' in reference:
            require(hashlib.sha256(raw).hexdigest() == reference['sha256'], 'Historical input bytes differ')
        return raw
    template = json.loads(historical({'path': str(commission_template)}))
    native = json.loads(historical(template['registrationProfile']))
    mapping = json.loads(historical(template['identityMapping']))
    commission = compile_commission(definition, records, runtime, base, compiled,
                                    native, mapping, template['execution'])
    # Exact mapping/registration compilation above rejects silently changing
    # the resident count, entitlements or the native pair.
    output.mkdir(mode=0o700)
    def save(name, raw):
        path = output / name
        with path.open('xb') as stream:
            stream.write(raw)
        path.chmod(0o600)
        return {'path': str(path)}
    def document(name, value):
        return save(name, json.dumps(value, sort_keys=True, separators=(',', ':')).encode())
    compiled_ref = document('compiled-values.json', compiled)
    scope = dict(commissionDigest=commission.digest, cityId=commission.city.definition.city_id,
                 configRevision=commission.city.config_revision, configDigest=commission.city.config_digest,
                 context=commission.context, namespace=commission.namespace)
    source_document = dict(schemaVersion='cityverse.bootstrap-commission/v1',
        cityInput={'path': inputs['cityInput']}, baseValues=document('base-values.json', base),
        compiledValues=compiled_ref, registrationProfile=document('registration-profile.json', native),
        identityMapping=document('identity-mapping.json', mapping), execution=template['execution'],
        commissionDigest=commission.digest)
    commission_ref = document('commission.json', source_document)
    post_renderer = Path(__file__).resolve().parents[4] / 'infrastructure/onprem/scripts/post-render.sh'
    require(post_renderer.is_file(), 'Project post-renderer is missing')
    import sys
    render_environment = dict(os.environ, CITYVERSE_NAMESPACE=commission.namespace,
        CITYVERSE_OFFLINE_PREVIEW='1', CITYVERSE_CITY_INPUTS_FILE=str(current_city_inputs))
    render_environment['PATH'] = str(Path(sys.executable).parent) + os.pathsep + os.environ.get('PATH', '')
    if fresh_sources is not None:
        render_environment.pop('CITYVERSE_OFFLINE_PREVIEW', None)
    try:
        render = runner(['helm', 'template', 'cityverse', str(chart_directory), '--skip-tests',
            '--namespace', commission.namespace, '--values', compiled_ref['path'],
            '--post-renderer', str(post_renderer)], env=render_environment,
            capture_output=True, text=True, check=True, timeout=120)
    except subprocess.CalledProcessError as error:
        diagnostic = save('render-error.log', (error.stderr or '').encode()[:1048576])
        raise ValueError('Helm render failed; private diagnostic: ' + diagnostic['path']) from None
    manifest_ref = save('rendered.yaml', render.stdout.encode())
    for rendered_object in yaml.safe_load_all(render.stdout):
        require(not (rendered_object.get('kind') == 'Secret' and
            rendered_object.get('type') in {'kubernetes.io/dockerconfigjson', 'kubernetes.io/dockercfg'}),
            'Retired private-registry credential in staged render')
        pod = rendered_object.get('spec', {}) if rendered_object.get('kind') == 'Pod' else \
            rendered_object.get('spec', {}).get('template', {}).get('spec', {})
        require('imagePullSecrets' not in pod, 'Retired image pull credential in staged render')
        for container in pod.get('containers', []) + pod.get('initContainers', []):
            command = ' '.join(container.get('command', []) + container.get('args', []))
            require(re.search(r'\bapt(?:-get)?\s+[^;&\n]*\binstall\b', command) is None,
                    'Runtime package installation is retired; select the reusable offline init profile')
    raw_digest = hashlib.sha256(render.stdout.encode()).hexdigest()
    observed_mapping = rendered_observation_mapping(Path(manifest_ref['path']), compiled,
        manifest_digest='sha256:' + raw_digest, namespace=commission.namespace)
    mapping_ref = document('observation-mapping.json', observed_mapping)
    imported = {}
    def import_value(value):
        if isinstance(value, list):
            return [import_value(item) for item in value]
        if not isinstance(value, dict):
            return value
        if value.get('apiVersion') and value.get('kind'):
            return deepcopy(value)
        if set(value) in ({'path'}, {'path', 'sha256'}):
            path = value['path']
            raw = historical(value)
            if path in imported:
                require(imported[path] is not None, 'Configuration source cycle')
                return imported[path]
            index = len(imported)
            try:
                content = json.loads(raw)
            except (UnicodeDecodeError, json.JSONDecodeError):
                result = save('import-' + str(index) + Path(path).suffix, raw)
                imported[path] = result
                return result
            # A dependency cycle is not an authorization alias.
            imported[path] = None
            content = import_value(content)
            result = document('import-' + str(index) + '.json', content)
            imported[path] = result
            return result
        result = {}
        for key, item in value.items():
            if key in {'validFrom', 'validUntil', 'authorizedImages',
                       'crictlSha256', 'kubeletExecutableSha256', 'hostAdmissionPolicySha256'}:
                continue
            if value.get('schemaVersion') == 'cityverse.local-runtime-absence/v2' and key == 'kubeletConfig':
                historical(item)
                # This is the live kubelet --config filename, not an artifact
                # to relocate. CRI/socket/executable strings likewise stay put.
                result[key] = {'path': item['path']}
            else:
                result[key] = import_value(item)
        for key, item in scope.items():
            if key in result:
                result[key] = item
        schema = result.get('schemaVersion')
        if schema == 'cityverse.host-admission/v1':
            result['schemaVersion'] = 'cityverse.host-admission/v2'
        if schema == 'cityverse.deployment-artifacts/v1':
            result = normalize_artifact_policy(result)
        if 'renderedManifest' in result:
            result['renderedManifest'] = manifest_ref
        if 'observationMapping' in result:
            result['observationMapping'] = mapping_ref
        return result
    if fresh_sources is not None:
        # Already generated in this private output directory for this exact
        # commission. Preserve shared file identity with operator.env.
        root = fresh_sources(commission, manifest_ref, observed_mapping, document)
    else:
        previous_root = json.loads(historical({'path': str(deployment_sources_template)}))
        previous_root.pop('bootstrapContinuation', None)
        root = import_value(previous_root)
    require(all(value is not None for value in imported.values()), 'Configuration source cycle')
    if 'runtimeAbsence' in root:
        runtime = json.loads(Path(root['runtimeAbsence']['path']).read_bytes())
        runtime['hostAdmissionPolicyPath'] = root['hostAdmissionPolicy']['path']
        root['runtimeAbsence'] = document('runtime-absence.json', runtime)
    plan = json.loads(Path(root['deploymentPlan']['path']).read_bytes())
    documents = list(yaml.safe_load_all(render.stdout))
    names = {(value['kind'], value['metadata']['name']) for value in documents}
    require({(item['kind'], item['name']) for item in plan['creates'] + plan['retained']} == names,
            'Current render changes deployment object set; explicit placement plan required')
    plan['renderedManifest'] = manifest_ref
    plan['commissionDigest'] = commission.digest
    root['deploymentPlan'] = document('deployment-plan.json', plan)
    root_ref = document('deployment-sources.json', root)
    # Full normal validation, not a staged reader that ignores absent policies.
    configuration = DeploymentSourcesConfiguration(path=root_ref['path'], commission=commission)
    deployment_plan(configuration)
    if fresh_sources is not None:
        from backend.onprem.runtime.sources.bootstrap_configuration import deployment_artifact_policy
        deployment_artifact_policy(configuration, documents)
    environment = dict(CITYVERSE_BOOTSTRAP_COMMISSION_FILE=commission_ref['path'],
        CITYVERSE_DEPLOYMENT_SOURCES_FILE=root_ref['path'],
        CITYVERSE_OBSERVATION_SOURCES_FILE=root['observationSources']['path'],
        CITYVERSE_CITY_INPUTS_FILE=str(current_city_inputs),
        CITYVERSE_HOST_ADMISSION_POLICY_FILE=root['hostAdmissionPolicy']['path'])
    host_policy = json.loads(Path(root['hostAdmissionPolicy']['path']).read_bytes())
    environment['CITYVERSE_ONPREM_UE_STATE_FILE'] = host_policy['journalPaths']['runtime-generations']
    environment['CITYVERSE_LOCAL_STATE_FILE'] = str(Path(host_policy['journalPaths']['intent-journal']).with_name('cityverse-onprem-state.json'))
    return dict(status='staged-not-activated', nativeWrites=fresh_sources is not None, journalWrites=False,
                residents=commission.count, environment=document('environment.json', environment))
