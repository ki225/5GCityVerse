import json
import sqlite3

from backend.onprem.policy.policy_safety import policy_inventory_clear, policy_quarantine_clear


def test_unknown_action_fences_runtime_until_verified_journal_release(tmp_path):
    registry = tmp_path / "registry.json"
    journal = tmp_path / "actions.sqlite"
    registry.write_text(json.dumps({"version": 1, "actions": [{"journal": str(journal), "actionId": "lost"}]}))
    assert policy_quarantine_clear(registry) is False  # Missing journal must not be created.
    assert not journal.exists()
    with sqlite3.connect(journal) as db:
        db.execute("CREATE TABLE policy_actions(id TEXT,record TEXT)")
        db.execute("INSERT INTO policy_actions VALUES (?,?)", ("lost", json.dumps({"state": "outcome_unknown"})))
    assert policy_quarantine_clear(registry) is False
    with sqlite3.connect(journal) as db:
        db.execute("UPDATE policy_actions SET record=?", (json.dumps({"state": "released"}),))
    assert policy_quarantine_clear(registry) is True
    assert registry.exists()  # The failed experiment registry remains an audit trail.


def test_corrupt_registry_is_not_empty_state(tmp_path):
    registry = tmp_path / "registry.json"
    registry.write_text("not json")
    assert policy_quarantine_clear(registry) is False


def test_inventory_requires_existing_manifest_journals_and_all_rows(tmp_path):
    inventory, journal = tmp_path / "inventory.json", tmp_path / "journal.sqlite"
    assert policy_inventory_clear(inventory) is False
    inventory.write_text(json.dumps({"version": 1, "journals": []}))
    assert policy_inventory_clear(inventory) is False
    inventory.write_text(json.dumps({"version": 1, "journals": [str(journal)]}))
    assert policy_inventory_clear(inventory) is False
    assert not journal.exists()
    with sqlite3.connect(journal) as db:
        db.execute("CREATE TABLE policy_actions(id TEXT, record TEXT)")
    assert policy_inventory_clear(inventory) is True
    with sqlite3.connect(journal) as db:
        db.executemany("INSERT INTO policy_actions VALUES (?,?)", [
            ("listed", json.dumps({"state": "released"})),
            ("unlisted", json.dumps({"state": "outcome_unknown"}))])
    assert policy_inventory_clear(inventory) is False
    with sqlite3.connect(journal) as db:
        db.execute("UPDATE policy_actions SET record=? WHERE id='unlisted'", (json.dumps({"state": "guard_rejected"}),))
    assert policy_inventory_clear(inventory) is True


def test_inventory_rejects_corruption_relative_paths_and_second_unsafe_journal(tmp_path):
    inventory = tmp_path / "inventory.json"
    for raw in ("not json", "null", json.dumps({"version": 1, "journals": ["relative.db"]})):
        inventory.write_text(raw)
        assert policy_inventory_clear(inventory) is False
    journals = [tmp_path / "one.db", tmp_path / "two.db"]
    for journal in journals:
        with sqlite3.connect(journal) as db:
            db.execute("CREATE TABLE policy_actions(id TEXT,record TEXT)")
            db.execute("INSERT INTO policy_actions VALUES (?,?)", ("a", json.dumps({"state": "released"})))
    inventory.write_text(json.dumps({"version": 1, "journals": list(map(str, journals))}))
    assert policy_inventory_clear(inventory) is True
    with sqlite3.connect(journals[1]) as db:
        db.execute("UPDATE policy_actions SET record='broken'")
    assert policy_inventory_clear(inventory) is False


def test_optional_legacy_quarantine_remains_separate(tmp_path):
    assert policy_quarantine_clear(tmp_path / "missing.json") is True
    assert policy_inventory_clear(tmp_path / "missing.json") is False
