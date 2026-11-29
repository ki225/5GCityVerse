"""Owner-only regular files: validation, JSON reads and exclusive writes."""
from backend.onprem.core.errors import EvidenceIntegrityFault, EvidenceUnavailable
import hashlib
import json
import os
from pathlib import Path
import stat

from backend.onprem.storage.core import codec


def private_regular(path):
    """Canonical absolute regular file owned by this user with no group/other access."""
    path = Path(path)
    if not path.is_absolute() or path.is_symlink() or path.resolve() != path:
        raise EvidenceIntegrityFault('Host admission path is not canonical')
    info = path.stat()
    if not stat.S_ISREG(info.st_mode) or (os.name != 'nt' and
            (info.st_uid != os.geteuid() or info.st_mode & 0o077)):
        raise EvidenceIntegrityFault('Host admission file ownership is invalid')
    return path, info


def private_document(path):
    """(decoded JSON, sha256 of the raw bytes); duplicate keys and concurrent change are refused."""
    path, before = private_regular(path)
    raw = path.read_bytes()
    after = path.stat()
    if len(raw) > 1048576 or (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (
            after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns):
        raise EvidenceUnavailable('Host admission document changed')

    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise EvidenceIntegrityFault('Duplicate host admission field')
            result[key] = value
        return result
    return json.loads(raw, object_pairs_hook=unique), hashlib.sha256(raw).hexdigest()


def write_private(path, value, *, error=None):
    """Create a new absolute 0600 JSON file (sorted, strict) and return its sha256.

    Never overwrites. ``error`` is called with a code string to build the
    exception for a refused path or oversized value; default ValueError.
    """
    fail = error or ValueError
    path = Path(path)
    if not (path.is_absolute() and not path.is_symlink() and not path.exists()):
        raise fail('exclusive_absolute_receipt_required')
    raw = codec.dumps(value, compact=False).encode()
    if len(raw) > 1024 * 1024:
        raise fail('receipt_too_large')
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, 'wb') as handle:
        handle.write(raw)
        handle.flush()
        os.fsync(handle.fileno())
    return hashlib.sha256(raw).hexdigest()
