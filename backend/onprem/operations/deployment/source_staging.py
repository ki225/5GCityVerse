"""Stage commissioned source configuration for a bootstrap continuation."""
from __future__ import annotations
import hashlib
import json
import os
import subprocess
from pathlib import Path


import re

def stage_source_configuration(*, current_city_inputs, commission_template,
                               chart_directory,
                               output_directory, fresh_sources, runner=subprocess.run):
    """Compile/render a new path-only source tree, without activating it.

    The selected city input is explicit: a zero-UE example cannot silently
    replace a resident city. Original source documents and journals are never
    rewritten. Historical digest fields are checked only while importing bytes.
    """
    import yaml
    from infrastructure.onprem.city_compiler.authority import recompile
    from infrastructure.onprem.city_compiler.input import load_city
    from infrastructure.onprem.city_compiler.admission import rendered_observation_mapping
    from backend.onprem.runtime.sources.bootstrap_configuration import (
        observation_file,
        compile_commission,
        DeploymentSourcesConfiguration,
    )
    from backend.onprem.runtime.sources.bootstrap_configuration import deployment_plan
    from backend.onprem.core.config_files import require
    output = Path(output_directory)
    require(output.is_absolute() and not output.exists(), 'New absolute output directory required')
    compiled, inputs = recompile(str(current_city_inputs))
    definition, records, _ = load_city(inputs['cityInput'])
    template = json.loads(observation_file({'path': str(commission_template)}))
    registration = json.loads(observation_file(template['registrationProfile']))
    mapping = json.loads(observation_file(template['identityMapping']))
    commission = compile_commission(definition, records, compiled,
                                    registration, mapping, template['execution'])
    # Exact mapping/registration compilation above rejects silently changing
    # the resident count, entitlements or the pair.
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
    source_document = dict(schemaVersion='cityverse.bootstrap-commission/v1',
        cityInput={'path': inputs['cityInput']},
        compiledValues=compiled_ref, registrationProfile=document('registration-profile.json', registration),
        identityMapping=document('identity-mapping.json', mapping), execution=template['execution'])
    commission_ref = document('commission.json', source_document)
    post_renderer = Path(__file__).resolve().parents[4] / 'infrastructure/onprem/scripts/post-render.sh'
    require(post_renderer.is_file(), 'Project post-renderer is missing')
    import sys
    render_environment = dict(os.environ, CITYVERSE_NAMESPACE=commission.namespace,
        CITYVERSE_CITY_INPUTS_FILE=str(current_city_inputs))
    render_environment['PATH'] = str(Path(sys.executable).parent) + os.pathsep + os.environ.get('PATH', '')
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
    root = fresh_sources(commission, manifest_ref, observed_mapping, document)
    plan = json.loads(Path(root['deploymentPlan']['path']).read_bytes())
    documents = list(yaml.safe_load_all(render.stdout))
    names = {(value['kind'], value['metadata']['name']) for value in documents}
    require({(item['kind'], item['name']) for item in plan['creates'] + plan['retained']} == names,
            'Current render changes deployment object set; explicit placement plan required')
    plan['renderedManifest'] = manifest_ref
    root['deploymentPlan'] = document('deployment-plan.json', plan)
    root_ref = document('deployment-sources.json', root)
    configuration = DeploymentSourcesConfiguration(path=root_ref['path'], commission=commission)
    deployment_plan(configuration)
    environment = dict(CITYVERSE_BOOTSTRAP_COMMISSION_FILE=commission_ref['path'],
        CITYVERSE_DEPLOYMENT_SOURCES_FILE=root_ref['path'],
        CITYVERSE_OBSERVATION_SOURCES_FILE=root['observationSources']['path'],
        CITYVERSE_CITY_INPUTS_FILE=str(current_city_inputs))
    return dict(environment=document('environment.json', environment))
