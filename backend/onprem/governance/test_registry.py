import ast
import json
import unittest
from pathlib import Path

from backend.onprem.governance.registry import AgentRegistry


def native_actions():
    path = Path(__file__).parents[1] / "runtime" / "scenarios" / "decision_actions.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    catalog = next(n for n in tree.body if getattr(n, "name", None) == "action_catalog")
    names = set()
    for node in ast.walk(catalog):
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "dict":
            names.update(k.arg for k in node.keywords)
        if isinstance(node, ast.Subscript) and getattr(node.value, "id", None) == "catalog":
            names.add(node.slice.value)
    return names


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
        self.assertEqual([a["id"] for a in self.registry.discover("update_qos")], ["qos"])
        self.assertEqual(self.registry.discover("update_qos", "ran"), [])

    def test_every_native_action_has_one_executor(self):
        executors = [a for a in self.registry.discover() if a["role"] == "executor"]
        actions = [name for a in executors for name in a["capabilities"]]
        self.assertEqual(sorted(actions), sorted(native_actions()))
        for name in actions:
            self.assertIn(name, self.registry.executor_for(name)["capabilities"])

    def test_disable_fails_closed_and_reenables(self):
        self.registry.set_active("qos", False)
        self.assertEqual(self.registry.discover("update_qos"), [])
        with self.assertRaises(PermissionError):
            self.registry.resolve("qos")
        with self.assertRaises(PermissionError):
            self.registry.executor_for("update_qos")
        self.assertTrue(AgentRegistry().resolve("qos")["active"])
        self.registry.set_active("qos", True)
        self.assertTrue(self.registry.resolve("qos")["active"])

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
