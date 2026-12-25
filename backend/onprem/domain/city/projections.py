"""Read the pinned compiler authority and project declared infrastructure."""
from copy import deepcopy

from backend.onprem.domain.city.definitions import DEFAULT_COVERAGE_RADIUS_M


def infra_from_compiled(values):
    city, contract = values['city'], values['compiledCity']
    central, selected = values['bootstrap']['centralSiteId'], values['bootstrap']['selectedGnbId']
    sites = [dict(id=name, tier=row['tier'], position=dict(zip(('x', 'y'), row['position'])),
        admissionBudget=deepcopy(row['admissionBudget']), managementMode='declared', runtime=None)
        for name, row in city['sites'].items()]
    sites.extend(dict(id=g['id'], tier='ran', position=dict(zip(('x', 'y'), g['position'])),
                      managementMode='declared', runtime=None,
                      coverageRadiusM=g.get('coverageRadiusM', DEFAULT_COVERAGE_RADIUS_M)) for g in city['gnbs'])
    # This adapter's physical names are explicit compiler outputs, not site-ID guesses.
    workloads = []
    for component in contract['coreComponents']:
        name = component['name']
        if name == 'upf':
            workload, resources = values['bootstrap']['upf']['name'], values['bootstrap']['upf']['resources']
        elif name in city['core']:
            workload, resources = name, city['core'][name]['resources']
        elif name == 'mongodb':
            workload, resources = 'mongodb', values['free5gc']['mongodb']['resources']
        else:
            workload = 'free5gc-' + name
            resources = values['free5gc'][workload][name]['resources']
        workloads.append(dict(workload=workload, function=component['nfType'] or name,
            siteId=central, resources=deepcopy(resources), category='nf' if component['kind'] == 'nf' else 'service',
            effectState='declared'))
    for upf in city.get('upfs', ()):
        if not upf['replicas']:
            workloads.append(dict(workload=upf['name'], function='UPF', siteId=upf['site'],
                                  resources=deepcopy(upf['resources']), category='nf', effectState='declared'))
    for gnb_id in (selected, *values['bootstrap'].get('additionalGnbIds', ())):
        ran = next(g for g in city['gnbs'] if g['id'] == gnb_id)
        workloads.append(dict(workload=ran['workload'], function='gNB', siteId=gnb_id,
            resources=deepcopy(city['gnbResources']), category='ran', effectState='declared'))
    return dict(schemaVersion='cityverse.infra-config/v2', source='operator-pinned-city-compiler',
        cityId=contract['cityId'], configRevision=contract['configRevision'], configDigest=contract['configDigest'],
        profilePins=deepcopy(contract['profilePins']), coordinates=deepcopy(city['coordinates']),
        sites=sites, workloads=workloads)


def declared_cells(city):
    return [dict(cellId=g['id'], position=dict(zip(('x', 'y'), g['position'])),
                 serviceIds=deepcopy(g['serviceIds']), runtime=None, effectState='declared',
                 coverageRadiusM=g.get('coverageRadiusM', DEFAULT_COVERAGE_RADIUS_M)) for g in city['gnbs']]


def catalog(city):
    return dict(schemaVersion='cityverse.city-catalog/v2', source='operator-pinned-city-compiler',
        cityId=city['cityId'], configRevision=city['configRevision'], configDigest=city['configDigest'],
        profilePins=deepcopy(city['profilePins']), runtimeProfile=deepcopy(city['runtimeProfile']),
        coordinateUnit='m', coordinates=deepcopy(city['coordinates']),
        catalogDigest=city['configDigest'], nativeConnectivityVerified=False,
        sites=[dict(siteId=name, tier=row['tier'], position=dict(zip(('x', 'y'), row['position'])),
            admissionBudget=deepcopy(row['admissionBudget']), allowedWorkloadKinds=deepcopy(row['allowedWorkloadKinds']),
            deploymentEligibility=row['deploymentEligibility'], effectState='declared', runtime=None)
            for name, row in city['sites'].items()],
        gnbs=declared_cells(city), services=deepcopy(city['slices']))

def city_projection(values):
    city = deepcopy(values['city'])
    contract = values['compiledCity']
    city.update(cityId=contract['cityId'], configRevision=contract['configRevision'],
        configDigest=contract['configDigest'], profilePins=deepcopy(contract['profilePins']),
        runtimeProfile=deepcopy(contract['runtimeProfile']), bootstrap=deepcopy(values['bootstrap']),
        effectState='declared', nativeBootstrapExecuted=False)
    return city
