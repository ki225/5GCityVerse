"""Runtime-wide fence for unresolved policy experiments and durable actions.

Registry entries are retained after release for audit. Missing/corrupt referenced
journals are not interpreted as empty policy state. No HTTP unlock is provided.
"""
import json
from pathlib import Path
import sqlite3


def policy_inventory_clear(inventory: Path) -> bool:
    """Mandatory scenario inventory: every action in every journal must be safe.

    Policy writers register the journal before their first intent. An existing
    empty table is valid; a missing manifest, empty inventory, or absent table is
    not evidence of a clean runtime. The older optional quarantine is separate.
    """
    try:
        data = json.loads(inventory.read_text(encoding="utf-8"))
        journals = data.get("journals")
        if data.get("version") != 1 or not isinstance(journals, list) or not journals:
            return False
        if any(not isinstance(item, str) or not Path(item).is_absolute() for item in journals):
            return False
        if len({str(Path(item).resolve()) for item in journals}) != len(journals):
            return False
        for name in journals:
            db = sqlite3.connect(Path(name).as_uri() + "?mode=ro", uri=True, timeout=2)
            try:
                rows = db.execute("SELECT id,record FROM policy_actions").fetchall()
            finally:
                db.close()
            if len({row[0] for row in rows}) != len(rows):
                return False
            for identifier, raw in rows:
                record = json.loads(raw)
                if (not isinstance(identifier, str) or not identifier or not isinstance(record, dict)
                        or record.get("state") not in {"released", "rejected", "guard_rejected"}):
                    return False
        return True
    except (OSError, ValueError, TypeError, KeyError, AttributeError, sqlite3.Error):
        return False


def policy_quarantine_clear(registry: Path) -> bool:
    if not registry.exists():
        return True
    try:
        data = json.loads(registry.read_text(encoding="utf-8"))
        if data.get("version") != 1 or not isinstance(data.get("actions"), list) or not data["actions"]:
            return False
        for item in data["actions"]:
            path = Path(item["journal"])
            if not path.is_absolute():
                return False
            db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=2)
            try:
                row = db.execute("SELECT record FROM policy_actions WHERE id=?", (item["actionId"],)).fetchone()
            finally:
                db.close()
            if not row or json.loads(row[0]).get("state") not in {"released", "rejected", "guard_rejected"}:
                return False
        return True
    except (OSError, ValueError, TypeError, KeyError, AttributeError, sqlite3.Error):
        return False
