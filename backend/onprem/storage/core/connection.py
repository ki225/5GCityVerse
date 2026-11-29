"""Open SQLite journals and enforce their transaction and schema contracts."""
from backend.onprem.core.errors import EvidenceUnavailable
from collections import deque
from contextlib import contextmanager
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from os.path import normcase
from pathlib import Path
import re
import sqlite3
from threading import Condition, Lock, get_ident
import time
from weakref import WeakValueDictionary

from backend.onprem.storage.core import codec
from backend.onprem.storage.core.host_admission import host_journal_fence

_registry = WeakValueDictionary()
_registry_lock = Lock()


def _reset_after_fork():
    global _registry_lock
    _registry_lock = Lock()


if hasattr(os, 'register_at_fork'):
    os.register_at_fork(after_in_child=_reset_after_fork)

# Exception types and flags callers need without importing sqlite3 themselves.
DatabaseError = sqlite3.Error
OperationalError = sqlite3.OperationalError
IntegrityError = sqlite3.IntegrityError
Row = sqlite3.Row
SQLITE_BUSY = sqlite3.SQLITE_BUSY
SQLITE_LOCKED = sqlite3.SQLITE_LOCKED




_MODES = ('ro', 'rw', 'create')
_SYNCHRONOUS = {'OFF', 'NORMAL', 'FULL', 'EXTRA'}


@contextmanager
def open_db(path, *, mode='rw', timeout=5.0, row=False, foreign_keys=False,
            synchronous=None, query_only=False, snapshot=False, fenced=None, mkdir=False):
    """Open one SQLite file for the duration of the context; always closes it.

    mode 'ro': URI mode=ro with query_only on, never creates the file.
    mode 'rw': URI mode=rw, an existing file only (a typo must not manufacture an empty journal).
    mode 'create': plain path, creates the file when absent.
    fenced=None means host-fenced for rw/create and unfenced for ro. A fenced
    connection enters the host journal fence before connecting and leaves it
    after closing, so an enrolled journal is never touched outside the fence.
    snapshot issues BEGIN so reads share one snapshot. This never commits.
    """
    if mode not in _MODES:
        raise ValueError('Unknown database mode')
    if synchronous is not None and str(synchronous).upper() not in _SYNCHRONOUS:
        raise ValueError('Unknown synchronous level')
    path = Path(path)
    if mkdir:
        path.parent.mkdir(parents=True, exist_ok=True)
    if fenced is None:
        fenced = mode != 'ro'
    fence = host_journal_fence(path) if fenced else None
    if fence is not None:
        fence.__enter__()
    try:
        if mode == 'create':
            db = sqlite3.connect(path, timeout=timeout)
        else:
            uri = path.resolve().as_uri() + '?mode=' + mode
            db = sqlite3.connect(uri, uri=True, timeout=timeout)
        try:
            if row:
                db.row_factory = sqlite3.Row
            if mode == 'ro' or query_only:
                db.execute('PRAGMA query_only=ON')
            if synchronous is not None:
                db.execute('PRAGMA synchronous=' + str(synchronous).upper())
            if foreign_keys:
                db.execute('PRAGMA foreign_keys=ON')
            if snapshot:
                db.execute('BEGIN')
            yield db
        finally:
            db.close()
    finally:
        if fence is not None:
            fence.__exit__(None, None, None)


class Journal:
    """Base of every repository that owns one SQLite file.

    Subclasses set ``SCHEMA`` (idempotent DDL statements) and call
    ``initialize``; connection style is chosen here, never per call site.
    ``fenced`` is explicit per repository: None follows ``open_db`` (fenced
    writes), False keeps a journal outside the host fence.
    """
    SCHEMA = ()

    def __init__(self, path, *, timeout=5.0, row=False, foreign_keys=False, create=False, fenced=None,
                 mkdir=False):
        self.path = Path(path)
        self._timeout, self._row, self._foreign_keys = timeout, row, foreign_keys
        self._create, self._fenced, self._mkdir = create, fenced, mkdir

    def _options(self, override, *, fenced):
        options = dict(timeout=self._timeout, row=self._row, foreign_keys=self._foreign_keys,
                       fenced=fenced, mkdir=self._mkdir)
        options.update(override)
        return options

    @contextmanager
    def read(self, **override):
        """Read-only snapshot connection; unfenced unless the caller says otherwise."""
        options = self._options(override, fenced=False)
        options.setdefault('snapshot', True)
        if 'mkdir' not in override:
            options['mkdir'] = False  # a read never creates directories
        with open_db(self.path, mode='ro', **options) as db:
            yield db

    @contextmanager
    def write(self, *, begin='IMMEDIATE', synchronous=None, **override):
        """Fence + connect + BEGIN (or none) + commit/rollback + close.

        ``begin=None`` leaves transaction control to the body (implicit
        transactions, explicit BEGIN or several commits) but still commits on
        success and rolls back on error.
        """
        options = self._options(override, fenced=self._fenced)
        mode = options.pop('mode', 'create' if self._create else 'rw')
        with open_db(self.path, mode=mode, synchronous=synchronous, **options) as db:
            try:
                if begin is not None:
                    db.execute('BEGIN ' + begin)
                yield db
                db.commit()
            except BaseException:
                db.rollback()
                raise

    def initialize(self):
        """Create the current schema in an empty or existing journal."""
        with self.write(mode='create', begin=None) as db:
            ensure_schema(db, self.SCHEMA)


def journal_census(path, *, source, required_tables, deadline_at, metadata=None,
                   conflict=ValueError, revision=None):
    """Whole existing writer DB in one read transaction; private rows, never public.

    Include lazily-created child journals too. A table/row added during native
    capture changes the closing revision. SQLite may use WAL coordination files;
    neither schema creation nor authority updates are performed here.

    ``conflict`` is the exception class for an unusable journal and ``revision``
    the digest function of the closing census; the allocation layer supplies
    its own so that core stays free of domain types.
    """
    if revision is None:
        def revision(value):
            return 'sha256:' + codec.digest(value)
    path = Path(path)
    now = datetime.now(timezone.utc)
    if (not path.is_absolute() or path.is_symlink() or not path.is_file()
            or deadline_at.tzinfo is None or now >= deadline_at):
        raise conflict('capacity_journal_unavailable')
    before = path.stat()
    with open_db(path.resolve(), mode='ro', row=True, snapshot=True, fenced=False,
                 timeout=(deadline_at - now).total_seconds()) as db:
        db.set_progress_handler(lambda: int(datetime.now(timezone.utc) >= deadline_at), 100)
        names = [r[0] for r in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
        if not set(required_tables) <= set(names):
            raise conflict('capacity_journal_schema_missing')
        tables, columns = {}, {}
        for name in names:
            if not re.fullmatch(r'[A-Za-z_][A-Za-z_0-9]*', name):
                raise conflict('capacity_journal_schema_unsupported')
            rows = []
            cursor = db.execute('SELECT * FROM "' + name + '"')
            columns[name] = [c[0] for c in cursor.description]
            if isinstance(required_tables, dict) and not set(required_tables.get(name, ())) <= set(columns[name]):
                raise conflict('capacity_journal_columns_missing')
            for stored in cursor:
                item = dict(stored)
                if name == 'city_population_seed':
                    # Diagnostic observations/history are not capacity or
                    # dispatch authority. Keep every real seed/roster field.
                    item.pop('bootstrap_observation', None)
                for key, value in item.items():
                    if isinstance(value, str) and value[:1] in ('{', '['):
                        if source == 'round-native-dispatch' and (name, key) in {
                                ('scenario_control_events', 'value'), ('scenario_authority', 'value'),
                                ('rounds', 'snapshot')}:
                            # Ownership and dispatch rows remain available for accounting.
                            # Seal the historical bodies so each capacity fence still
                            # detects changes without repeatedly expanding the history.
                            item[key] = 'sha256:' + sha256(value.encode()).hexdigest()
                            continue
                        decoded = json.loads(value)
                        if (source == 'intent-journal' and name == 'operations' and key == 'value'
                                and isinstance(decoded, dict) and 'scenario_iteration' in decoded):
                            audit_fields = decoded.keys() & {'before', 'after', 'discussion', 'scenario_control_receipt'}
                            if audit_fields:
                                seal = 'sha256:' + sha256(value.encode()).hexdigest()
                                for field in audit_fields:
                                    decoded[field] = seal
                        item[key] = decoded
                rows.append(item)
                if len(rows) > 100000:
                    raise conflict('capacity_journal_scope_too_large')
            tables[name] = sorted(rows, key=codec.dumps)
        result = dict(schemaVersion='cityverse.capacity-journal-census/v1', source=source,
                      sourcePath=str(path.resolve()), sourceIdentity=[before.st_dev, before.st_ino],
                      observedAt=now.isoformat(), complete=True, tables=tables, columns=columns,
                      **(metadata or {}))
        after = path.stat()
        if ((before.st_dev, before.st_ino) != (after.st_dev, after.st_ino)
                or datetime.now(timezone.utc) >= deadline_at):
            raise conflict('capacity_journal_identity_or_deadline_changed')
        result['revision'] = revision({k: v for k, v in result.items() if k != 'observedAt'})
        return result


def _busy(message):
    error = sqlite3.OperationalError(message)
    error.sqlite_errorcode = sqlite3.SQLITE_BUSY
    error.sqlite_errorname = 'SQLITE_BUSY'
    return error


class WriterGate:
    def __init__(self, maximum_waiters=32):
        self.maximum_waiters = maximum_waiters
        self.condition = Condition()
        self.waiters = deque()
        self.owner = None

    @contextmanager
    def enter(self, timeout=10):
        deadline, ticket = time.monotonic() + timeout, object()
        with self.condition:
            if self.owner == get_ident():
                raise _busy('Nested ledger writer transaction is not supported')
            if len(self.waiters) >= self.maximum_waiters:
                raise _busy('Ledger writer queue is full')
            self.waiters.append(ticket)
            try:
                while self.owner is not None or self.waiters[0] is not ticket:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise _busy('Ledger writer queue deadline exceeded')
                    self.condition.wait(remaining)
                if deadline <= time.monotonic():
                    raise _busy('Ledger writer queue deadline exceeded')
                self.waiters.popleft()
                self.owner = get_ident()
            except BaseException:
                self.waiters.remove(ticket)
                self.condition.notify_all()
                raise
        try:
            # Share the original BEGIN wait budget with the FIFO wait.
            yield max(0., deadline - time.monotonic())
        finally:
            with self.condition:
                self.owner = None
                self.condition.notify_all()


def gate_for(path):
    key = normcase(str(Path(path).resolve()))
    with _registry_lock:
        gate = _registry.get(key)
        if gate is None:
            gate = _registry[key] = WriterGate()
        return gate


@contextmanager
def writer_slot(path, timeout=10):
    gate = gate_for(path)  # Hold the registry entry alive until release.
    with gate.enter(timeout) as remaining:
        yield remaining


@contextmanager
def controller_fence(path: Path):
    """Same controller byte lock, for a separate operator release process."""
    # Create a private file independent of the caller's umask. Existing lock
    # ownership/mode is never silently rewritten by an operator operation.
    descriptor = os.open(str(path) + '.lock', os.O_RDWR | os.O_CREAT, 0o600)
    handle = os.fdopen(descriptor, 'r+b')
    try:
        if os.name == 'nt':
            import msvcrt
            handle.seek(0)
            if not handle.read(1):
                handle.write(b'0')
                handle.flush()
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        handle.close()
        raise EvidenceUnavailable('UE controller owns host-loss release ledger') from None
    try:
        yield
    finally:
        handle.close()


class RoundDatabase:
    """Round ledger path with its writer FIFO.

    Reads of a DELETE-journal database use a read snapshot (``read_connection``).
    Every other journal mode falls back to ``connection()`` and so takes the
    writer reservation; the journal mode is never changed.
    """

    def __init__(self, path):
        self.path = Path(path)

    @contextmanager
    def readonly_connection(self, *, snapshot=True):
        """Read existing historical records without creating or migrating a DB."""
        with open_db(self.path.resolve(strict=True), mode='ro', timeout=10, snapshot=snapshot,
                     fenced=False) as db:
            yield db

    @contextmanager
    def connection(self, *, city_ledger=None):
        with writer_slot(self.path) as remaining:
            with open_db(self.path, mode='create', timeout=remaining, synchronous='FULL',
                         fenced=False) as db:
                phase, phase_started = 'configure', time.perf_counter()
                try:
                    if city_ledger is not None:
                        db.execute('ATTACH DATABASE ? AS city', (str(Path(city_ledger).resolve(strict=True)),))
                        # Both rollback journals participate in SQLite's super-journal.
                        for name in ('main', 'city'):
                            if db.execute('PRAGMA ' + name + '.journal_mode').fetchone()[0] not in (
                                    'delete', 'truncate', 'persist'):
                                raise sqlite3.OperationalError('Atomic admission release requires rollback journals')
                        db.execute('PRAGMA city.synchronous=FULL')
                        db.execute('PRAGMA foreign_keys=ON')
                    phase, phase_started = 'begin', time.perf_counter()
                    db.execute('BEGIN IMMEDIATE')
                    phase, phase_started = 'body', time.perf_counter()
                    yield db
                    phase, phase_started = 'commit', time.perf_counter()
                    db.commit()
                except BaseException as error:
                    if isinstance(error, sqlite3.Error):
                        try:
                            error.onprem_transaction_phase = phase
                            error.onprem_transaction_elapsed_ms = (time.perf_counter() - phase_started) * 1000
                        except Exception:
                            pass  # Diagnostics must not replace the original failure.
                    db.rollback()
                    raise

    @contextmanager
    def read_connection(self):
        """Read DELETE snapshots; preserve the writer fence in other modes."""
        # as_uri quotes spaces, '?' and '#'; mode=ro must never create a ledger.
        with open_db(self.path, mode='ro', timeout=10, snapshot=True, fenced=False) as db:
            try:
                # BEGIN alone is deferred. Take a real read lock before inspecting
                # the mode, so it cannot change between this choice and projection.
                db.execute('SELECT 1 FROM sqlite_master LIMIT 1').fetchone()
                if db.execute('PRAGMA journal_mode').fetchone()[0] == 'delete':
                    yield db
                    db.commit()
                    return
                db.rollback()
            except BaseException:
                db.rollback()
                raise
        # In WAL even EXCLUSIVE permits readers. Retain the original writer
        # reservation for every non-DELETE mode; never change the journal mode.
        with self.connection() as db:
            db.execute('PRAGMA query_only=ON')
            yield db

_IDENTIFIER = re.compile(r'[a-z_][a-z0-9_]*')
_SCHEMAS = frozenset({'main', 'temp', 'scenario', 'population', 'intent', 'city'})


def _identifier(name):
    """Table and column names are caller constants; anything else is refused."""
    if not isinstance(name, str) or not _IDENTIFIER.fullmatch(name):
        raise ValueError('Unsafe SQL identifier')
    return name


def table_exists(db, name, schema='main'):
    if schema not in _SCHEMAS:
        raise ValueError('Unknown database schema')
    return db.execute(f"SELECT 1 FROM {schema}.sqlite_master WHERE type='table' AND name=?",
                      (name,)).fetchone() is not None


def ensure_schema(db, ddl):
    """Execute each DDL statement; statements must be idempotent (IF NOT EXISTS)."""
    for statement in ddl:
        db.execute(statement)


def cas_update(db, table, values, where, *, revision=None, bump=True, conflict):
    """UPDATE one row guarded by ``where`` and optionally by its ``revision``.

    A rowcount other than one raises ``conflict(message)``. ``bump`` increments
    the revision column in the same statement. Identifiers must be constants.
    """
    _identifier(table)
    assignments = [f'{_identifier(key)}=?' for key in values]
    parameters = list(values.values())
    if bump and revision is not None:
        assignments.append('revision=revision+1')
    conditions = [f'{_identifier(key)}=?' for key in where]
    parameters.extend(where.values())
    if revision is not None:
        conditions.append('revision=?')
        parameters.append(revision)
    cursor = db.execute(f'UPDATE {table} SET {", ".join(assignments)} WHERE {" AND ".join(conditions)}',
                        parameters)
    if cursor.rowcount != 1:
        raise conflict(f'{table} update conflict')
