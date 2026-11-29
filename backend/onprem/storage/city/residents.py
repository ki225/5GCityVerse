"""Persist the commissioned roster and the result of each registration."""
import json
from backend.onprem.domain.city.population import canonical
from backend.onprem.domain.city.startup import public_registration
from backend.onprem.storage.core.connection import Journal


class ResidentPopulationRepository(Journal):
    def __init__(self, path):
        super().__init__(path, row=True, create=True, mkdir=True, timeout=10)

    def initialize(self, roster):
        with self.write() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS city_population_meta (
                singleton INTEGER PRIMARY KEY, population_revision INTEGER NOT NULL,
                allocation_revision INTEGER NOT NULL)""")
            db.execute("INSERT OR IGNORE INTO city_population_meta VALUES (1,0,0)")
            db.execute("""CREATE TABLE IF NOT EXISTS city_residents (
                device_id TEXT PRIMARY KEY, citizen_id TEXT UNIQUE NOT NULL, subscription_key TEXT UNIQUE NOT NULL,
                value TEXT NOT NULL, unavailable_reason TEXT NOT NULL DEFAULT '', registration_result TEXT)""")
            db.execute("""CREATE TABLE IF NOT EXISTS city_bootstrap_targets (
                commission_digest TEXT NOT NULL, target TEXT NOT NULL, result TEXT NOT NULL,
                PRIMARY KEY (commission_digest,target))""")
            for resident in roster:
                db.execute("""INSERT INTO city_residents (device_id,citizen_id,subscription_key,value)
                    VALUES (?,?,?,?) ON CONFLICT(device_id) DO UPDATE SET value=excluded.value""",
                    (resident.device_id, resident.citizen_id, canonical([resident.network_scope, resident.supi]),
                     canonical(resident.to_dict())))

    def record_registration(self, resident, commission_digest, result):
        with self.write() as db:
            db.execute('''INSERT INTO city_residents
                (device_id, citizen_id, subscription_key, value, registration_result, unavailable_reason)
                VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(device_id) DO UPDATE SET
                citizen_id=excluded.citizen_id, subscription_key=excluded.subscription_key,
                value=excluded.value, registration_result=excluded.registration_result,
                unavailable_reason=CASE WHEN unavailable_reason IN ('','registration-failed')
                                        THEN excluded.unavailable_reason ELSE unavailable_reason END''',
                (resident.device_id, resident.citizen_id, canonical([resident.network_scope, resident.supi]),
                 canonical(resident.to_dict()), canonical(dict(result, commissionDigest=commission_digest)),
                 'registration-failed' if result['state'] == 'failed' else ''))
            db.execute('UPDATE city_population_meta SET population_revision=population_revision+1 WHERE singleton=1')
            return self._revision(db)

    def save_target(self, commission_digest, target, result):
        with self.write() as db:
            db.execute('INSERT INTO city_bootstrap_targets VALUES (?,?,?) ON CONFLICT(commission_digest,target) '
                       'DO UPDATE SET result=excluded.result', (commission_digest, target, canonical(result)))

    def registration_results(self, commission_digest):
        with self.read() as db:
            rows = (json.loads(r[0]) for r in db.execute(
                'SELECT registration_result FROM city_residents WHERE registration_result IS NOT NULL'))
            targets = {r[0]: json.loads(r[1]) for r in db.execute(
                'SELECT target,result FROM city_bootstrap_targets WHERE commission_digest=?', (commission_digest,))}
            return self._revision(db), targets, {r['ueId']: r for r in rows if r['commissionDigest'] == commission_digest}

    @staticmethod
    def _revision(db):
        row = db.execute('SELECT * FROM city_population_meta WHERE singleton=1').fetchone()
        return {'populationRevision': row['population_revision'], 'allocationRevision': row['allocation_revision']}

    def snapshot(self):
        with self.read() as db:
            residents = []
            for row in db.execute('SELECT * FROM city_residents ORDER BY device_id'):
                value = json.loads(row['value'])
                state = 'available' if value['enabled'] and not row['unavailable_reason'] else 'unavailable'
                residents.append(dict(citizenId=value['citizen_id'], deviceId=value['device_id'],
                    enabled=value['enabled'], status=state, scenarioId=None, allocation=None, position=None,
                    sourceLocation=None, registration=public_registration(json.loads(row['registration_result']))
                    if row['registration_result'] else None))
            return dict(schemaVersion='cityverse.city-population/v1', **self._revision(db),
                initialized=bool(residents), total=len(residents), residents=residents,
                **{key: sum(r['status'] == key for r in residents) for key in ('available','allocated','unavailable')})
