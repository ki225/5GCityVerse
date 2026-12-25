from pathlib import Path
import runpy
from types import SimpleNamespace
import unittest

from backend.onprem.domain.city.definitions import Position
from backend.onprem.domain.city.profiles import ProfileCatalog, profile_record
from backend.onprem.domain.city.projections import declared_cells
from backend.onprem.domain.city.startup import eligible_cells, in_coverage
from backend.onprem.domain.city.validation import validate_definition
from infrastructure.onprem.city_compiler.compiler import compile_city
from infrastructure.onprem.city_compiler.input import load

CHART = Path(__file__).resolve().parents[4] / 'infrastructure' / 'onprem'


def cell(name, x, radius=10, services=('embb',)):
    return {'id': name, 'position': [x, 0], 'coverageRadiusM': radius, 'serviceIds': list(services)}


def access(mode, gnb_id='a'):
    return SimpleNamespace(access_mode=mode, gnb_id=gnb_id)


class EligibilityTest(unittest.TestCase):
    def test_boundary_is_inclusive(self):
        self.assertTrue(in_coverage(cell('a', 10), Position(0, 0)))
        self.assertFalse(in_coverage(cell('a', 10), Position(-0.001, 0)))

    def test_missing_radius_defaults_to_6000(self):
        old = {'position': [0, 0]}
        self.assertTrue(in_coverage(old, Position(6000, 0)))
        self.assertFalse(in_coverage(old, Position(6000.001, 0)))

    def test_order_ties_services_and_out_of_coverage(self):
        cells = [cell('far', 9), cell('b', 5), cell('a', -5), cell('out', 11),
                 cell('other', 1, services=('mmtc',))]
        found = eligible_cells(access('nearest-deployed-gnb'), cells, Position(0, 0), ('embb',))
        self.assertEqual(['a', 'b', 'far'], [row['id'] for row in found])
        self.assertEqual([], eligible_cells(access('nearest-deployed-gnb'), cells, Position(100, 0)))
        self.assertEqual([], eligible_cells(access('nearest-deployed-gnb'), cells, Position(0, 0), ('embb', 'mmtc')))

    def test_fixed_association_never_falls_back(self):
        cells = [cell('a', 5), cell('b', 1)]
        fixed = access('fixed-logical-association')
        self.assertEqual(['a'], [row['id'] for row in eligible_cells(fixed, cells, Position(0, 0))])
        self.assertEqual([], eligible_cells(fixed, cells, Position(-6, 0)))


class DeclarationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.build = staticmethod(runpy.run_path(str(CHART / 'examples' / 'city-20ue' / 'generate.py'))['build'])

    def validate(self, documents):
        catalog = ProfileCatalog(tuple(profile_record(p['ref'], p['version'], p['kind'], p['data'])
                                       for p in documents['profiles']))
        return validate_definition(documents['city']['definition'], catalog)

    def test_nf_budget_includes_bootstrap_and_rejects_negative(self):
        documents = self.build(4, 2)
        data = next(p['data'] for p in documents['profiles'] if p['ref'] == 'core-capabilities')
        for n in (-1, 0, 8):
            data['maxNfPods'] = n
            self.assertFalse(self.validate(documents).valid)
        data['maxNfPods'] = 9
        self.assertTrue(self.validate(documents).valid)
        del data['maxNfPods']
        self.assertTrue(self.validate(documents).valid)

    def test_upf_slots_are_disjoint_and_require_both_n3_directions(self):
        documents = self.build(4, 2)
        links = next(p for p in documents['profiles'] if p['kind'] == 'connectivity')['data']['links']
        links[:] = [l for l in links if l['fromId'] != 'edge-ne']
        base = load(CHART / 'values.yaml')
        base['bootstrap']['upf'] = load(CHART / 'profiles' / 'shared-upf.yaml')
        city = compile_city(documents['city']['definition'], documents['profiles'], documents['runtime'], base)['city']
        self.assertEqual(len(city['upfs']), 11)
        self.assertEqual(sum(u['replicas'] for u in city['upfs']), 1)
        self.assertEqual(len(city['n3Links']), 44)
        self.assertNotIn('edge-ne', {u['site'] for u in city['upfs']})
        for field in ('n3Host', 'n4Address', 'n6Host'):
            self.assertEqual(len(set(u[field] for u in city['upfs'])), 11)
        for service in city['slices']:
            self.assertEqual(len({u['uePools'][service] for u in city['upfs']}), 11)

    def test_radius_must_be_positive_finite_and_on_gnb(self):
        documents = self.build(4, 2)
        facilities = documents['city']['definition']['facilities']
        gnb = next(f for f in facilities if f['kind'] == 'gnb')
        for value in (0, -1, float('inf'), float('nan'), None, True, '5'):
            gnb['coverageRadiusM'] = value
            self.assertFalse(self.validate(documents).valid, value)
        del gnb['coverageRadiusM']
        facilities[0]['coverageRadiusM'] = 100
        self.assertFalse(self.validate(documents).valid)

    def test_compiles_and_projects_declared_and_default_radius(self):
        documents = self.build(4, 3)
        definition, runtime = documents['city']['definition'], documents['runtime']
        runtime['gnbTransports'].pop('gnb-3')
        next(f for f in definition['facilities'] if f['id'] == 'gnb-3')['coverageRadiusM'] = 2500
        base = load(CHART / 'values.yaml')
        base['bootstrap']['upf'] = load(CHART / 'profiles' / 'shared-upf.yaml')
        city = compile_city(definition, documents['profiles'], runtime, base)['city']
        expected = {'gnb-1': 6000, 'gnb-2': 6000, 'gnb-3': 2500}
        self.assertEqual(expected, {g['id']: g['coverageRadiusM'] for g in city['gnbs']})
        self.assertEqual(expected, {g['cellId']: g['coverageRadiusM'] for g in declared_cells(city)})


if __name__ == '__main__':
    unittest.main()
