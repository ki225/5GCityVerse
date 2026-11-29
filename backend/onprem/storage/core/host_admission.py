"""Cross-process host admission: the pinned policy, its lock and the journal fences.

Host admission exclusion is separate from a SQLite transaction. Native I/O
never holds a database transaction open. The persisted policy is rediscovered
by journal path; an API request cannot choose a lock or mode.
"""
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
from contextlib import contextmanager
from copy import deepcopy
import os
from pathlib import Path
from threading import Lock, RLock, local
import time

from backend.onprem.core.journal_sources import CAPACITY_JOURNAL_SOURCES
from backend.onprem.storage.core import codec
from backend.onprem.storage.core.private_files import private_document, private_regular

_host_registry_lock = Lock()
_host_locks = {}
_host_local = local()
_host_pid = os.getpid()
_host_policies = {}
_host_descriptors = set()

# Validation results keyed by file signatures: each connection re-checks the policy, lock,
# journals and markers, which would otherwise re-read and re-hash them every time. A cached
# result is reused only while every file it was derived from is unchanged (same inode,
# size and timestamps), so any edit, replacement or symlink swap re-validates in full.
_policy_cache = {}
_marker_cache = {}


def _signature(path):
    info = os.lstat(path)
    return (info.st_dev, info.st_ino, info.st_mtime_ns, info.st_ctime_ns, info.st_size)


def _signatures(paths):
    return tuple((str(path), _signature(path)) for path in paths)


def _unchanged(signatures):
    try:
        return all(_signature(path) == signature for path, signature in signatures)
    except OSError:
        return False


def _reset_host_after_fork():
    global _host_pid, _host_locks, _host_local, _host_registry_lock, _host_descriptors
    for handle in _host_descriptors:
        handle.close()
    _host_pid, _host_locks, _host_local = os.getpid(), {}, local()
    _host_registry_lock, _host_descriptors = Lock(), set()
    _policy_cache.clear()
    _marker_cache.clear()


if hasattr(os, 'register_at_fork'):
    os.register_at_fork(after_in_child=_reset_host_after_fork)


def journal_preparation_census(path):
    """Private logical SQLite snapshot, including WAL rows and the entire schema.

    This is read-only and is deliberately not a public diagnostic response: row
    values can contain subscriber credentials. A pinned enrollment receipt uses
    only identity, revision and table counts returned by ``summary``.
    """
    path = Path(path)
    if not path.is_absolute() or path.is_symlink() or path.resolve() != path:
        raise EvidenceIntegrityFault('Journal preparation path is not canonical')
    if not path.exists():
        return {'summary': {'path': str(path), 'identity': None, 'revision': None,
                            'tables': {}}, 'schema': [], 'tables': {}}
    path, before = private_regular(path)
    from backend.onprem.storage.core.connection import open_db  # connection imports this module
    with open_db(path, mode='ro', timeout=5, snapshot=True) as db:
        schema = [list(row) for row in db.execute(
            'SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY type,name')]
        tables = {}
        for kind, name, _, _ in schema:
            if kind != 'table':
                continue
            quoted = '"' + name.replace('"', '""') + '"'
            columns = [row[1] for row in db.execute('PRAGMA table_info(' + quoted + ')')]
            rows = db.execute('SELECT * FROM ' + quoted + ' LIMIT 100001').fetchall()
            if len(rows) > 100000:
                raise EvidenceIntegrityFault('Journal preparation census exceeds bound')
            def encode(value):
                return {'sqliteBlobHex': value.hex()} if isinstance(value, bytes) else value
            rows = [dict(zip(columns, map(encode, row))) for row in rows]
            rows.sort(key=lambda row: codec.dumps(row, compact=False))
            tables[name] = {'columns': columns, 'rows': rows}
        # SQLite supplies one transaction-consistent view even with uncheckpointed WAL.
        raw = codec.dumps({'schema': schema, 'tables': tables})
    _, after = private_regular(path)
    identity = [before.st_dev, before.st_ino]
    if identity != [after.st_dev, after.st_ino]:
        raise EvidenceUnavailable('Journal replaced during preparation census')
    return {'summary': {'path': str(path), 'identity': identity,
                        'revision': codec.sha256_text(raw),
                        'tables': {key: len(value['rows']) for key, value in tables.items()}},
            'schema': schema, 'tables': tables}


def preparation_path(path):
    """Validate a future private file without creating it or its ancestors."""
    path = Path(path)
    if not path.is_absolute() or path.is_symlink() or path.resolve() != path:
        raise EvidenceIntegrityFault('Preparation requires a canonical absolute path')
    if path.exists():
        private_regular(path)
    else:
        parent = path.parent
        while not parent.exists():
            parent = parent.parent
        if parent.is_symlink() or not parent.is_dir() or parent.resolve() != parent:
            raise EvidenceIntegrityFault('Preparation parent is not a canonical directory')
        if os.name != 'nt' and parent.stat().st_uid != os.geteuid():
            raise EvidenceIntegrityFault('Preparation parent belongs to another user')
    return path


def create_preparation_file(path, content=b''):
    """Create only a previously validated absent private file, never overwrite."""
    path = preparation_path(path)
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'wb') as stream:
        stream.write(content)
        stream.flush()
        os.fsync(stream.fileno())


def auxiliary_journal_paths(value):
    paths = value.get('auxiliaryJournalPaths', {})
    if (type(paths) is not dict or paths and set(paths) != {'service-routes'}
            or any(type(path) is not str or not path for path in paths.values())
            or set(paths.values()) & (set(value['journalPaths'].values()) | {value['lockPath']})):
        raise EvidenceIntegrityFault('Host auxiliary journal authority is invalid')
    return paths


def preparation_host_policy(reference, *, scope, journal_paths, auxiliary_paths):
    """Validate the pinned authority before enrollment; runtime validation is stricter."""
    if type(reference) is not dict or set(reference) != {'path'}:
        raise EvidenceIntegrityFault('Preparation host policy path required')
    value, digest = private_document(reference['path'])
    fields = {'schemaVersion', 'mode', 'commissionDigest', 'context', 'namespace',
              'lockPath', 'journalPaths'}
    if (type(value) is not dict
            or not fields <= set(value) or set(value) - fields - {'auxiliaryJournalPaths'}
            or value['schemaVersion'] != 'cityverse.host-admission/v2'
            or value['mode'] != 'bootstrap-exclusive'
            or set(journal_paths) != CAPACITY_JOURNAL_SOURCES
            or value['journalPaths'] != journal_paths
            or any(value.get(key) != expected for key, expected in scope.items())):
        raise EvidenceIntegrityFault('Preparation host authority differs')
    if auxiliary_journal_paths(value) != auxiliary_paths:
        raise EvidenceConflict('Preparation requires the exact pinned auxiliary route journal')
    old = _host_policies.get((value['context'], value['namespace']))
    if old is not None and old.path != reference['path']:
        raise EvidenceConflict('Preparation process scope already belongs to another policy')
    preparation_path(value['lockPath'])
    for path in set(journal_paths.values()) | set(auxiliary_paths.values()):
        preparation_path(path)
        marker = preparation_path(path + '.host-admission.json')
        if marker.exists() and private_document(marker)[0] != reference:
            raise EvidenceIntegrityFault('Journal has foreign host enrollment')
    return value


class HostAdmissionGate:
    """Pinned bootstrap-exclusive host writer gate; no default mutation grant.

    Every enrolled journal connection joins this lock. Unenrolled native mutators
    are denied during bootstrap-exclusive mode, including remote controllers.
    A bootstrap sender must still pass its independent final capacity guard.
    """
    def __init__(self, path):
        self.path = str(path)
        self._policy()

    @property
    def sha256(self):
        """Current policy content identity for evidence, never an approval."""
        return private_document(self.path)[1]

    def _policy(self):
        """The validated policy; re-validated whenever any file it depends on changes."""
        entry = _policy_cache.get(self.path)
        if entry is not None and _unchanged(entry[0]):
            return deepcopy(entry[1])
        try:
            before = _signatures([self.path])
        except OSError:
            before = None  # let the full validation raise the precise error
        value, dependencies = self._validated_policy()
        if before is not None:
            after = _signatures([self.path, *dependencies])
            if after[0] == before[0]:
                _policy_cache[self.path] = (after, deepcopy(value))
        return value

    def _validated_policy(self):
        """Full validation; returns the policy and the files whose state it depends on."""
        value, actual = private_document(self.path)
        fields = {'schemaVersion', 'mode', 'commissionDigest', 'context', 'namespace',
                  'lockPath', 'journalPaths'}
        if (type(value) is not dict
                or not fields <= set(value) or set(value) - fields - {'auxiliaryJournalPaths'}
                or value['schemaVersion'] != 'cityverse.host-admission/v2'
                or value['mode'] != 'bootstrap-exclusive'
                or type(value['journalPaths']) is not dict
                or set(value['journalPaths']) != CAPACITY_JOURNAL_SOURCES
                or any(type(value[k]) is not str or not value[k] for k in
                       ('commissionDigest', 'context', 'namespace', 'lockPath'))):
            raise EvidenceIntegrityFault('Host admission policy is invalid')
        _, lock_info = private_regular(value['lockPath'])
        if lock_info.st_size < 1:
            raise EvidenceIntegrityFault('Host admission lock must contain one byte')
        expected = {'path': self.path}
        auxiliary = auxiliary_journal_paths(value)
        dependencies = [value['lockPath']]
        for path in list(value['journalPaths'].values()) + list(auxiliary.values()):
            private_regular(path)
            marker, _ = private_document(str(path) + '.host-admission.json')
            if marker != expected:
                raise EvidenceConflict('Host admission writer enrollment differs')
            dependencies += [path, str(path) + '.host-admission.json']
        return value, dependencies

    @contextmanager
    def enter(self, *, timeout=15, mutation=False, commission_digest=None, context=None, namespace=None):
        global _host_pid, _host_locks, _host_local
        if os.getpid() != _host_pid:
            # Forked children must acquire their own descriptor, never inherit
            # the parent's in-memory reentrancy permission.
            _reset_host_after_fork()
        policy = self._policy()
        if mutation and ((context, namespace, commission_digest) !=
                (policy['context'], policy['namespace'], policy['commissionDigest'])):
            raise EvidenceConflict('Nonbootstrap native writer is fenced')
        key = policy['lockPath']
        with _host_registry_lock:
            lock = _host_locks.setdefault(key, RLock())
        if not lock.acquire(timeout=timeout):
            raise EvidenceUnavailable('Host admission writer is busy')
        opened = None
        held = getattr(_host_local, 'held', {})
        deadline = time.monotonic() + timeout
        try:
            if key not in held:
                path, before = private_regular(key)
                opened = path.open('r+b')
                _host_descriptors.add(opened)
                if (os.fstat(opened.fileno()).st_dev, os.fstat(opened.fileno()).st_ino) != (before.st_dev, before.st_ino):
                    raise EvidenceUnavailable('Host admission lock replaced')
                while True:
                    try:
                        if os.name == 'nt':
                            import msvcrt
                            opened.seek(0)
                            msvcrt.locking(opened.fileno(), msvcrt.LK_NBLCK, 1)
                        else:
                            import fcntl
                            fcntl.flock(opened, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        break
                    except OSError:
                        if time.monotonic() >= deadline:
                            raise EvidenceUnavailable('Host admission writer is busy') from None
                        time.sleep(min(.02, max(0, deadline-time.monotonic())))
                held[key] = (before.st_dev, before.st_ino)
                _host_local.held = held
                if not hasattr(_host_local, 'fds'):
                    _host_local.fds = {}
                _host_local.fds[key] = opened.fileno()
            _, current = private_regular(key)
            if held[key] != (current.st_dev, current.st_ino) or self._policy() != policy:
                raise EvidenceUnavailable('Host admission authority changed while waiting')
            yield _host_local.fds[key]
            _, current = private_regular(key)
            if held[key] != (current.st_dev, current.st_ino) or self._policy() != policy:
                raise EvidenceUnavailable('Host admission authority changed during operation')
        finally:
            if opened is not None:
                if key in held:
                    held.pop(key)
                    _host_local.fds.pop(key, None)
                _host_descriptors.discard(opened)
                opened.close()
            lock.release()


class JournalPreparationGate(HostAdmissionGate):
    """Explicit schema preparation joins the runtime OS lock before enrollment.

    This grants no native mutation authority. Missing journal files/markers are
    permitted only here, so normal HostAdmissionGate remains fail-closed.
    """
    def __init__(self, reference, *, scope, journal_paths, auxiliary_paths):
        self.scope, self.journal_paths = dict(scope), dict(journal_paths)
        self.auxiliary_paths = dict(auxiliary_paths)
        super().__init__(reference['path'])

    def _policy(self):
        value = preparation_host_policy({'path': self.path},
            scope=self.scope, journal_paths=self.journal_paths, auxiliary_paths=self.auxiliary_paths)
        _, info = private_regular(value['lockPath'])
        if info.st_size < 1:
            raise EvidenceIntegrityFault('Preparation host lock must contain one byte')
        return value


def _marker_document(marker):
    """Enrollment marker contents, re-read only when the marker file changed."""
    key = str(marker)
    try:
        signature = _signature(marker)
    except OSError:
        signature = None
    entry = _marker_cache.get(key)
    if signature is not None and entry is not None and entry[0] == signature:
        return deepcopy(entry[1])
    value, _ = private_document(marker)
    if signature is not None and _signature(marker) == signature:
        _marker_cache[key] = (signature, deepcopy(value))
    return value


def host_admission_gate(*, journal_path=None):
    """Read an existing enrollment; never create an authority as a side effect."""
    reference = None
    if journal_path is not None:
        marker = Path(str(Path(journal_path).resolve()) + '.host-admission.json')
        if marker.exists() or marker.is_symlink():
            reference = _marker_document(marker)
    environment = os.environ.get('CITYVERSE_HOST_ADMISSION_POLICY_FILE')
    if reference is None and environment:
        reference = {'path': environment}
    if reference is None:
        return None
    if type(reference) is not dict or set(reference) != {'path'}:
        raise EvidenceConflict('Exact host admission policy reference required')
    gate = HostAdmissionGate(reference['path'])
    policy = gate._policy()
    allowed = set(policy['journalPaths'].values()) | set(auxiliary_journal_paths(policy).values())
    if journal_path is not None and str(Path(journal_path).resolve()) not in allowed:
        return None  # A different, nonenrolled authority is not this host writer.
    key = (policy['context'], policy['namespace'])
    old = _host_policies.get(key)
    if old is not None and old.path != gate.path:
        raise EvidenceConflict('Host admission process scope already enrolled')
    _host_policies[key] = gate
    return gate


@contextmanager
def host_journal_fence(path):
    gate = host_admission_gate(journal_path=path)
    if gate is None:
        yield
    else:
        with gate.enter():
            yield


@contextmanager
def host_native_fence(context, namespace, *, commission_digest=None):
    gate = host_admission_gate() or _host_policies.get((context, namespace))
    if gate is None:
        if _host_policies or os.environ.get('CITYVERSE_BOOTSTRAP_COMMISSION_FILE'):
            raise EvidenceIntegrityFault('Native host admission gate is not commissioned')
        yield
    else:
        with gate.enter(mutation=True, commission_digest=commission_digest, context=context, namespace=namespace):
            yield


def require_remote_writer_unfenced():
    """A local file lock cannot commission a remote native mutator."""
    if (host_admission_gate() is not None or _host_policies
            or os.environ.get('CITYVERSE_BOOTSTRAP_COMMISSION_FILE')):
        raise EvidenceIntegrityFault('Remote native writer is not commissioned for bootstrap exclusion')
