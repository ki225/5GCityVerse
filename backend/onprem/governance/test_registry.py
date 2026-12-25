import json
import unittest

from backend.onprem.governance.managed_actions import ACTION_FIELDS, RETIRED_ACTIONS
from backend.onprem.governance.registry import AgentRegistry


class AgentRegistryTest(unittest.TestCase):
    def setUp(self):
        self.registry = AgentRegistry()

    def test_identities_and_filters(self):
        agents = self.registry.discover()
        json.dumps(agents)
        self.assertEqual(
            [a["id"] for a in agents], ["planner", "monitor", "qos", "ran", "core", "resource"]
        )
        self.assertEqual([a["id"] for a in self.registry.discover(domain="ran")], ["ran"])
        self.assertEqual([a["id"] for a in self.registry.discover("scale_nf")], ["resource"])
        self.assertEqual(self.registry.discover("scale_nf", "ran"), [])

    def test_only_scaling_is_executable_and_reviewers_observe(self):
        agents = {a["id"]: a for a in self.registry.discover()}
        executors = [a for a in agents.values() if a["role"] == "executor"]
        self.assertEqual([name for a in executors for name in a["capabilities"]], list(ACTION_FIELDS))
        for agent_id in ("qos", "ran", "core"):
            self.assertEqual((agents[agent_id]["role"], agents[agent_id]["capabilities"],
                              agents[agent_id]["scopes"]), ("observer", [], ["network:read"]))
        for name in RETIRED_ACTIONS:
            with self.assertRaises(KeyError):
                self.registry.executor_for(name)

    def test_disable_fails_closed_and_reenables(self):
        self.registry.set_active("resource", False)
        self.assertEqual(self.registry.discover("scale_nf"), [])
        with self.assertRaises(PermissionError):
            self.registry.resolve("resource")
        with self.assertRaises(PermissionError):
            self.registry.executor_for("scale_nf")
        self.assertTrue(AgentRegistry().resolve("resource")["active"])
        self.registry.set_active("resource", True)
        self.assertTrue(self.registry.resolve("resource")["active"])

    def test_rejects_unknown_and_non_bool(self):
        with self.assertRaises(KeyError):
            self.registry.resolve("intruder")
        with self.assertRaises(KeyError):
            self.registry.set_active("intruder", True)
        with self.assertRaises(KeyError):
            self.registry.executor_for("plan_actions")
        with self.assertRaises(TypeError):
            self.registry.set_active("qos", "false")

    def test_returned_data_does_not_alias_internals(self):
        agent = self.registry.resolve("monitor")
        agent["scopes"].append("qos:execute")
        agent["active"] = False
        self.assertEqual(self.registry.resolve("monitor")["scopes"], ["network:read"])
        self.assertTrue(self.registry.resolve("monitor")["active"])


if __name__ == "__main__":
    unittest.main()
