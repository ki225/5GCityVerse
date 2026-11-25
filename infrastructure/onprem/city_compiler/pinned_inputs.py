"""Regular-file input validation and content identifiers; no approval checks."""
import hashlib
from pathlib import Path


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha256(content):
    return "sha256:" + hashlib.sha256(content).hexdigest()


def exact_path(value):
    require(isinstance(value, str) and Path(value).is_absolute(), "authority paths must be absolute")
    path = Path(value)
    require(path == path.resolve(strict=True) and path.is_file() and not path.is_symlink(),
            "authority path changed or is indirect: " + value)
    return path


def checked_bytes(path):
    """Read a bounded, stable regular file, without any caller-approved digest."""
    target = exact_path(str(path))
    before = target.stat()
    with target.open("rb") as stream:
        value = stream.read(16_777_217)
    after = target.stat()
    require(len(value) <= 16_777_216, "configuration file exceeds 16 MiB")
    require((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns)
            == (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns)
            and len(value) == after.st_size,
            "configuration file changed while reading")
    return value
