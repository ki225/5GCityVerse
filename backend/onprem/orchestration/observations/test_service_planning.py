from pathlib import Path
import runpy
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

import msgspec

from backend.onprem.domain.city.profiles import ProfileCatalog, profile_record
from backend.onprem.domain.city.scenario import ScenarioDefinition
from backend.onprem.domain.city.validation import validate_definition
from backend.onprem.domain.intents.city_resolution import OBSERVE_CONTINUITY
from backend.onprem.domain.scenarios.spatial import application_limits
from backend.onprem.intents.application.city_demand_workspace import CityDemandWorkspace
from backend.onprem.intents.sources.city_demand_source import OperatorCityDemandAuthority, StartupMapping, compile_startup
from backend.onprem.operations.deployment.commission_catalog import catalog_document
from backend.onprem.orchestration.observations.service_planning import deployment_plan, draft_paths
from infrastructure.onprem.city_compiler.compiler import compile_city
from infrastructure.onprem.city_compiler.input import load


class PlanningTest(TestCase):
    def setUp(self):
        chart = Path(__file__).resolve().parents[4] / 'infrastructure/onprem'
        docs = runpy.run_path(str(chart / 'examples/city-20ue/generate.py'))['build']()
        records = tuple(profile_record(p['ref'], p['version'], p['kind'], p['data']) for p in docs['profiles'])
        city = validate_definition(docs['city']['definition'], ProfileCatalog(records)).normalized
        base = load(chart / 'values.yaml')
        base['bootstrap']['upf'] = load(chart / 'profiles/shared-upf.yaml')
        values = compile_city(docs['city']['definition'], docs['profiles'], docs['runtime'], base)
        self.commission = SimpleNamespace(city=city, compiled=values, source_profiles=records, count=20)
        self.app = next(p.ref for p in records if p.kind == 'application')
        bindings = {str(i): dict(ref=self.app) for i in range(20)}
        self.resources = dict(applications=dict(profileBindings=bindings))
        authority = OperatorCityDemandAuthority(self.commission, self.resources)
        with patch('backend.onprem.operations.deployment.commission_catalog.save_exact') as save:
            save.return_value = Path('layout.json')
            authority.catalog = catalog_document(self.commission, chart)
        self.template = msgspec.convert(save.call_args.args[1], type=ScenarioDefinition)
        self.mapping = msgspec.convert(authority.catalog['startup'], type=StartupMapping)
        self.source = authority.read(city.definition.city_id)
        self.source['serviceDemands'] = [dict(demandId='d', ueId='ue-001', serviceId='embb', continuityRequirement=OBSERVE_CONTINUITY,
                                             traffic=dict(profileId='web-browsing', loadParameters={}))]
        self.source['scenarioDemandRef'] = dict(scenarioRunId='test', revision='1')
        labels = [c['workload'] for c in values['city']['gnbs'] if 'networkIndex' in c]
        pods = [dict(metadata=dict(uid=name, labels={'app.kubernetes.io/name': name, 'cityverse.io/site': 'central'}),
                     status=dict(phase='Running', conditions=[dict(type='Ready', status='True')]))
                for name in labels + [values['bootstrap']['upf']['name']]]
        self.cache = SimpleNamespace(synced={'Pod'}, errors={}, list=lambda *args: pods)
        context = SimpleNamespace(bootstrap_commission=self.commission, kube_cache=self.cache)
        self.workspace = context.city_demand_workspace = CityDemandWorkspace(
            None, authority, slot_reader=lambda: bindings, path_reader=lambda s, r: draft_paths(context, s, r))

    def assess(self):
        return self.workspace._assessment(self.source, [], None)

    def test_only_improving_slots_for_observe_only_demand(self):
        cell = self.commission.compiled['city']['gnbs'][1]
        row = dict(ueId='u', state='traffic-active', actualGnbId=cell['id'], applicationSite='central',
                   position=dict(zip(('x', 'y'), cell['position'])), upfId='upf-shared', qualityTargets=[],
                   offeredBps=1_000_000, continuityRequirement=OBSERVE_CONTINUITY, path=dict(selectedRttMs=12))
        objects = {u['name']: dict(spec=dict(replicas=u['replicas'], template=dict(metadata=dict(
            labels={'nf': 'upf', 'cityverse.io/site': u['site']})))) for u in self.commission.compiled['city']['upfs']}
        cache = SimpleNamespace(synced={'Deployment'}, errors={}, list=lambda kind: objects.values(),
                                get=lambda kind, name: objects[name])
        context = SimpleNamespace(bootstrap_commission=self.commission, kube_cache=cache)
        options = {name: [1] for name in objects if name != 'upf-shared'}
        def plan(status):
            return deployment_plan(context, {'d': row}, dict(demands=dict(d=dict(status=status))), options)
        costs, eligible = plan('violated')
        self.assertEqual(eligible, {'upf-distributed-south-1': [1]})
        change = costs['options']['upf-distributed-south-1'][0]
        self.assertEqual(change['deltaCost'], 0.5)
        self.assertEqual(change['projectedPaths']['d']['afterRttMs'], 11)
        self.assertEqual(plan('met')[1], {})
        row['continuityRequirement'] = None
        self.assertEqual(plan('violated')[1], {})

    def test_current_and_proposed_coverage(self):
        self.assertEqual(application_limits(self.commission, self.app), {'central': 20})
        result = self.assess()
        self.assertEqual(result['status'], 'feasible')
        self.assertEqual(result['paths']['d']['status'], 'maintain')
        self.assertAlmostEqual(result['paths']['d']['minimumRttMs'], 13.2)
        demand = self.source['serviceDemands'][0]
        demand['position'] = dict(x=12000, y=18000)
        plan = self.assess()['paths']['d']
        self.assertEqual((plan['status'], plan['gnbId']), ('adjust', 'gnb-2'))
        demand['position'] = dict(x=19000, y=19000)
        self.assertEqual(self.assess()['reasons'], ['no_coverage'])
        demand['position'] = dict(x=0, y=0)
        self.assertEqual(self.assess()['reasons'], ['no_coverage'])
        self.cache.errors['Pod'] = 'offline'
        self.assertEqual(self.assess()['status'], 'unknown')

    def test_site_budget_and_session_conflicts(self):
        demand = self.source['serviceDemands'][0]
        self.source['serviceDemands'].append(dict(demand, demandId='second', serviceId='urllc'))
        self.assertEqual(self.assess()['reasons'], ['session_conflict'])
        self.source['serviceDemands'][1].update(ueId='ue-002')
        site = self.commission.compiled['city']['sites']['central']
        site['admissionBudget']['maxApplicationInstances'] = 1
        self.assertEqual(self.assess()['reasons'], ['no_application_site'])
        site['admissionBudget']['maxApplicationInstances'] = 20
        site['allowedWorkloadKinds'] = []
        self.assertEqual(self.assess()['reasons'], ['no_application_site'])

    def test_quality_concession_requires_opt_in_and_rechecks_the_path(self):
        demand = self.source['serviceDemands'][0]
        demand.update(position=dict(x=18000, y=15000), qualityLevel='高品質')
        demand['traffic']['profileId'] = 'online-gaming'
        self.assertEqual(self.assess()['alternatives'], [])
        result = self.workspace._assessment(self.source, ['d'], None)
        self.assertEqual(result['status'], 'infeasible')
        self.assertIn('rtt_exceeded', result['reasons'])
        self.assertEqual(result['alternatives'][0]['serviceDemands'][0]['qualityLevel'], '基本')
        self.assertEqual(demand['qualityLevel'], '高品質')
        demand.update(position=dict(x=0, y=0))
        self.assertEqual(self.workspace._assessment(self.source, ['d'], None)['alternatives'], [])

    def test_bidirectional_budget_counts_both_legs_and_keeps_whole_kbps(self):
        demand = self.source['serviceDemands'][0]
        demand['traffic']['profileId'] = 'video-meeting'
        result = self.workspace._assessment(self.source, ['d'], 3_001_000)
        self.assertEqual(result['requestedBps'], 4_000_000)
        option = result['alternatives'][0]
        self.assertEqual(option['totalBps'], 3_000_000)
        self.assertEqual(option['serviceDemands'][0]['traffic']['loadParameters']['targetSendRateBps'], 1_500_000)

    def test_all_presets_compile_into_directional_targets(self):
        demand = self.source['serviceDemands'][0]
        for service, entry in self.source['catalog']['services'].items():
            demand['serviceId'] = service
            for ref, traffic in entry['trafficProfiles'].items():
                demand['traffic']['profileId'] = ref
                bundle = compile_startup(self.source, self.commission, self.mapping, self.template, self.resources)
                payload = bundle['payload']
                self.assertEqual(payload['trafficProfileRefs']['d'], ref)
                directions = {t['direction'] for t in payload['qualityTargets']['d'] if t['unit'] == 'bps'}
                direction = traffic['direction']
                self.assertEqual(directions, {'UL', 'DL'} if direction == 'bidirectional' else {direction})
