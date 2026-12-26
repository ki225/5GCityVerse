"""Open SQLite journals and enforce their transaction and schema contracts."""
from contextlib import contextmanager
from pathlib import Path
import sqlite3
from threading import Lock


# Exception types and flags callers need without importing sqlite3 themselves.
OperationalError = sqlite3.OperationalError
SQLITE_BUSY = sqlite3.SQLITE_BUSY
SQLITE_LOCKED = sqlite3.SQLITE_LOCKED


_MODES = ('ro', 'rw', 'create')
_SYNCHRONOUS = {'OFF', 'NORMAL', 'FULL', 'EXTRA'}


@contextmanager
def open_db(path, *, mode='rw', timeout=5.0, row=False, foreign_keys=False,
            synchronous=None, query_only=False, snapshot=False, mkdir=False):
    """Open one SQLite file for the duration of the context; always closes it.

    mode 'ro': URI mode=ro with query_only on, never creates the file.
    mode 'rw': URI mode=rw, an existing file only (a typo must not manufacture an empty journal).
    mode 'create': plain path, creates the file when absent.
    snapshot issues BEGIN so reads share one snapshot. This never commits.
    """
    if mode not in _MODES:
        raise ValueError('Unknown database mode')
    if synchronous is not None and str(synchronous).upper() not in _SYNCHRONOUS:
        raise ValueError('Unknown synchronous level')
    path = Path(path)
    if mkdir:
        path.parent.mkdir(parents=True, exist_ok=True)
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


class Journal:
    """Shared SQLite repository transactions."""

    def __init__(self, path, *, timeout=5.0, row=False, foreign_keys=False, create=False,
                 mkdir=False):
        self.path = Path(path)
        self._timeout, self._row, self._foreign_keys = timeout, row, foreign_keys
        self._create, self._mkdir = create, mkdir

    def _options(self, override):
        options = dict(timeout=self._timeout, row=self._row, foreign_keys=self._foreign_keys,
                       mkdir=self._mkdir)
        options.update(override)
        return options

    @contextmanager
    def read(self, **override):
        """Open a read-only snapshot connection."""
        options = self._options(override)
        options.setdefault('snapshot', True)
        if 'mkdir' not in override:
            options['mkdir'] = False  # a read never creates directories
        with open_db(self.path, mode='ro', **options) as db:
            yield db

    @contextmanager
    def write(self, *, begin='IMMEDIATE', synchronous=None, **override):
        """Commit a successful write and roll back on failure.

        ``begin=None`` leaves transaction control to the body (implicit
        transactions, explicit BEGIN or several commits) but still commits on
        success and rolls back on error.
        """
        options = self._options(override)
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

class RoundDatabase:
    def __init__(self, path):
        self.path = Path(path)
        # Local choice: queue in-process writers here; SQLite's busy wait polls unordered and can starve one.
        self._writer = Lock()

    @contextmanager
    def readonly_connection(self, *, snapshot=True):
        with open_db(self.path, mode='ro', timeout=10, snapshot=snapshot) as db:
            yield db

    @contextmanager
    def connection(self):
        with self._writer, open_db(self.path, mode='create', timeout=10, synchronous='FULL') as db:
            try:
                db.execute('BEGIN IMMEDIATE')
                yield db
                db.commit()
            except BaseException:
                db.rollback()
                raise
