import json
import tempfile
import unittest
from pathlib import Path

from backend.onprem.storage.core.connection import RoundDatabase
from backend.onprem.storage.city.demands import CityDemandRepository
from backend.onprem.storage.scenario.direct_rounds import DirectRounds
from backend.onprem.storage.scenario.queue import ScenarioScheduleRepository


class RelatedOutcomesTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        database = RoundDatabase(Path(directory.name) / 'rounds.db')
        self.store = DirectRounds(ScenarioScheduleRepository(database))
        CityDemandRepository(Path(directory.name) / "rounds.db").initialize()

    def add(self, run, *decisions, revision='c', services=('video',), released=True, ue='ue-1', city='city'):
        demands = [dict(demandId=f'd{i}', ueId=ue, serviceId=s) for i, s in enumerate(services)]
        body = dict(requestId=run, cityScenarioDefinition=dict(
            scenarioRunId=run, configRevision=revision, demands=demands))
        with self.store.database.connection() as db:
            db.execute("INSERT INTO city_demand_runs VALUES(?,?,1,'frozen',0,0,0,?)", (run, city, run))
            db.execute('INSERT INTO scenario_submissions(queue_id,request_id,body,state,round_id,submitted_at) '
                       "VALUES(?,?,?,'completed',?,0)", ('q-' + run, run, json.dumps(body), run))
            db.execute('INSERT INTO rounds(round_id,network_json,snapshot,released) VALUES(?,?,?,?)',
                       (run, '{}', json.dumps(dict(queueId='q-' + run, aiDecisions=list(decisions))), released))

    @staticmethod
    def decision(action='update_qos', state='measured', same=True, after=2):
        rows = [dict(metric='app_received_bps', before=1, after=after, deltaDeficit=1)]
        return dict(id='private', action=action, measurementState=state, outcome='improved',
                    fulfilment='met', improved=True, choice=dict(demandId='d0'), reason='private',
                    comparisons={key: dict(ue='ue-1', sameJob=same, metrics=rows) for key in ('d0', 'd1')})

    def test_projects_aggregated_safe_fields(self):
        self.add('past', self.decision())
        self.add('current', self.decision(), released=False, ue='ue-2')
        self.assertEqual(self.store.related_outcomes('current'), [dict(
            action='update_qos', outcome='improved', fulfilment='met', improved=True,
            deficitChanges={'app_received_bps': 2})])

    def test_excludes_unrelated_unmeasured_open_and_later(self):
        self.add('other-city', self.decision(), city='other')
        self.add('revision', self.decision(), revision='other')
        self.add('service', self.decision(), services=('voice',))
        self.add('open', self.decision(), released=False)
        self.add('unmeasured', self.decision(state='round_ended'))
        self.add('current', self.decision())
        self.add('later', self.decision())
        self.assertEqual(self.store.related_outcomes('current'), [])

    def test_newest_first_with_limit(self):
        self.add('old', self.decision('old'))
        self.add('new', self.decision('first'), self.decision('second'))
        self.add('current')
        self.assertEqual([r['action'] for r in self.store.related_outcomes('current', limit=2)],
                         ['second', 'first'])
        self.assertEqual(len(self.store.related_outcomes('current')), 3)
        self.assertEqual(self.store.related_outcomes('current', limit=0), [])

    def test_omits_incomparable_deficits(self):
        self.add('past', self.decision(same=False), self.decision(after=None))
        self.add('current')
        self.assertEqual([r['deficitChanges'] for r in self.store.related_outcomes('current')], [{}, {}])

    def test_unknown_run(self):
        with self.assertRaises(KeyError):
            self.store.related_outcomes('missing')


if __name__ == '__main__':
    unittest.main()
