import tempfile
import unittest
from pathlib import Path

from backend.onprem.storage.core.connection import OperationalError
from backend.onprem.storage.journals.agents import AgentJournal


class AgentJournalTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / 'state' / 'agents.db'
        self.journal = AgentJournal(self.path)

    def test_uninitialized_journal_is_not_created(self):
        with self.assertRaises(OperationalError):
            self.journal.record('dispatch', 'qos')
        with self.assertRaises(OperationalError):
            self.journal.disabled()
        self.assertFalse(self.path.exists())

    def test_active_state_and_events_persist(self):
        self.journal.initialize()
        self.journal.set_active('qos', False)
        self.journal.set_active('ran', False)
        self.journal.set_active('ran', True)
        self.journal.initialize()
        reopened = AgentJournal(self.path)
        self.assertEqual(reopened.disabled(), ['qos'])
        self.assertEqual([(e['event'], e['agent_id']) for e in reopened.events()],
                         [('agent_enabled', 'ran'), ('agent_disabled', 'ran'), ('agent_disabled', 'qos')])

    def test_record_filters_by_run_newest_first(self):
        self.journal.initialize()
        self.journal.record('plan.proposed', 'planner', run='run/1')
        self.journal.record('dispatch', 'qos', run='run/2')
        self.journal.record('action-denied', 'qos', run='run/1', decision='d:1',
                            action='update_qos', reason='agent.disabled')
        events = self.journal.events(run='run/1')
        self.assertEqual([e['event'] for e in events], ['action-denied', 'plan.proposed'])
        self.assertEqual(
            {key: events[0][key] for key in ('agent_id', 'run', 'decision', 'action', 'reason')},
            dict(agent_id='qos', run='run/1', decision='d:1', action='update_qos',
                 reason='agent.disabled'))
        self.assertEqual([e['run'] for e in self.journal.events(limit=1)], ['run/1'])
        self.assertEqual(self.journal.events(run="' OR 1=1 --"), [])

    def test_rejects_free_form_values(self):
        self.journal.initialize()
        for event, agent_id, extra in (
                ('two words', 'qos', {}),
                ('dispatch', None, {}),
                ('dispatch', 'qos', dict(reason='failed: timed out')),
                ('dispatch', 'qos', dict(action={'name': 'update_qos'})),
                ('dispatch', 'qos', dict(run='x' * 257)),
                ('dispatch', 'qos', dict(decision=ValueError('boom')))):
            with self.assertRaises(ValueError):
                self.journal.record(event, agent_id, **extra)
        with self.assertRaises(TypeError):
            self.journal.set_active('qos', 'false')
        with self.assertRaises(ValueError):
            self.journal.events(limit=-1)
        self.assertEqual(self.journal.events(), [])

    def test_state_change_rolls_back_without_its_event(self):
        self.journal.initialize()
        with self.journal.write() as db:
            db.execute('DROP TABLE events')
        with self.assertRaises(OperationalError):
            self.journal.set_active('qos', False)
        self.assertEqual(self.journal.disabled(), [])


if __name__ == '__main__':
    unittest.main()
