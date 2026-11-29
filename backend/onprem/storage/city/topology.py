from __future__ import annotations

import json
import hashlib
import hmac

import msgspec

from backend.onprem.storage.core.connection import Journal
from backend.onprem.storage.core.codec import dumps


CITY_SNAPSHOT_SCHEMA = "cityverse.city-snapshot-storage/v1"


def _snapshot_record(snapshot):
    """Validate storage identity, not native truth/completeness or execution eligibility."""
    from backend.onprem.domain.city.observations import CitySnapshot
    if type(snapshot) is not CitySnapshot:
        raise ValueError("A typed CitySnapshot is required")
    snapshot = msgspec.convert(msgspec.to_builtins(snapshot), type=CitySnapshot, strict=True)
    if any(type(value) is not str or not value.strip() for value in
           (snapshot.city_id, snapshot.config_revision, snapshot.snapshot_revision, snapshot.scope)):
        raise ValueError("City snapshot identity must be explicit")
    if snapshot.evidence.revision != snapshot.snapshot_revision or snapshot.evidence.scope != snapshot.scope:
        raise ValueError("City snapshot evidence identity differs")
    encoded = dumps(msgspec.to_builtins(snapshot), ascii=False)
    digest = "sha256:" + hashlib.sha256(encoded.encode("utf-8")).hexdigest()
    return (snapshot.city_id, snapshot.snapshot_revision, snapshot.config_revision, snapshot.scope,
            CITY_SNAPSHOT_SCHEMA, encoded, digest)


def _decode_snapshot(row, city_id, revision):
    from backend.onprem.domain.city.observations import CitySnapshot
    if row[0] != city_id or row[1] != revision or row[4] != CITY_SNAPSHOT_SCHEMA:
        raise ValueError("Stored city snapshot identity/schema differs")
    if type(row[5]) is not str or type(row[6]) is not str:
        raise ValueError("Stored city snapshot payload/digest invalid")
    digest = "sha256:" + hashlib.sha256(row[5].encode("utf-8")).hexdigest()
    if not hmac.compare_digest(row[6], digest):
        raise ValueError("Stored city snapshot digest mismatch")
    snapshot = msgspec.json.decode(row[5], type=CitySnapshot)
    canonical = _snapshot_record(snapshot)
    # v1 snapshots written before definition pins remain immutable history.
    # Verify their original bytes/hash above; only the newly optional, absent
    # field may differ from today's encoder. Never synthesize authority pins.
    payload = json.loads(row[5])
    if "scenarioDefinitionPins" not in payload:
        current = json.loads(canonical[5])
        current.pop("scenarioDefinitionPins", None)
        historical = dumps(current, ascii=False)
        matches = canonical[:5] == tuple(row[:5]) and historical == row[5]
    else:
        matches = canonical == tuple(row)
    if not matches:
        raise ValueError("Stored city snapshot metadata/canonical payload differs")
    return snapshot


class TopologyHistory(Journal):
    def __init__(self, path):
        super().__init__(path, timeout=2, create=True, fenced=False, mkdir=True)

    def publish_city_snapshot(self, snapshot):
        """Atomically persist an immutable revision; partial evidence remains partial.

        The trusted collector owns source validation. This storage operation does
        not certify native completeness or refresh any observation timestamps.
        Canonical records are independent of the bounded round `samples` history.
        """
        record = _snapshot_record(snapshot)
        if self.path.is_symlink():
            raise ValueError("City snapshot store cannot be a symlink")
        with self.write() as db:
            db.execute('CREATE TABLE IF NOT EXISTS city_snapshots ('
                       'city_id TEXT NOT NULL, snapshot_revision TEXT NOT NULL, '
                       'config_revision TEXT NOT NULL, scope TEXT NOT NULL, schema_version TEXT NOT NULL, '
                       'value TEXT NOT NULL, digest TEXT NOT NULL, PRIMARY KEY(city_id,snapshot_revision))')
            prior = db.execute('SELECT city_id,snapshot_revision,config_revision,scope,schema_version,value,digest '
                               'FROM city_snapshots WHERE city_id=? AND snapshot_revision=?', record[:2]).fetchone()
            if prior is not None:
                _decode_snapshot(prior, *record[:2])
                if tuple(prior) != record:
                    raise ValueError("City snapshot revision is immutable")
            else:
                db.execute('INSERT INTO city_snapshots VALUES (?,?,?,?,?,?,?)', record)
        try:
            self.path.chmod(0o600)
        except OSError:
            pass
        return record[-1]

    def read_city_snapshot(self, city_id, snapshot_revision):
        """Exact read only: no schema/file creation, latest fallback, or native I/O."""
        if any(type(value) is not str or not value.strip() for value in (city_id, snapshot_revision)):
            raise ValueError("Exact city and snapshot revision required")
        if self.path.is_symlink():
            raise ValueError("City snapshot store cannot be a symlink")
        if not self.path.is_file():
            return None
        with self.read() as db:
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='city_snapshots'").fetchone() is None:
                return None
            row = db.execute('SELECT city_id,snapshot_revision,config_revision,scope,schema_version,value,digest '
                             'FROM city_snapshots WHERE city_id=? AND snapshot_revision=?',
                             (city_id, snapshot_revision)).fetchone()
            return _decode_snapshot(row, city_id, snapshot_revision) if row else None

    def append(self, sample, captured_at):
        with self.write(begin=None) as db:
            db.execute('CREATE TABLE IF NOT EXISTS samples (at REAL PRIMARY KEY, round_id TEXT, generation INTEGER, value TEXT NOT NULL)')
            db.execute('INSERT INTO samples VALUES (?,?,?,?)',
                (captured_at, sample['roundId'], sample['generation'], dumps(sample, sort=False, compact=False)))
            db.execute('DELETE FROM samples WHERE at < ?', (captured_at - 86400,))
            db.execute('DELETE FROM samples WHERE at NOT IN (SELECT at FROM samples ORDER BY at DESC LIMIT 5760)')
        try:
            self.path.chmod(0o600)
        except OSError:
            pass

    def at(self, when, round_id, generation):
        if not self.path.is_file():
            return None
        with self.read(snapshot=False) as db:
            row = db.execute('SELECT value FROM samples WHERE at<=? AND at>? AND round_id=? AND generation=? ORDER BY at DESC LIMIT 1',
                (when, when-30, round_id, generation)).fetchone()
        return json.loads(row[0]) if row else None
