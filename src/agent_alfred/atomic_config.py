"""Shared byte ownership for independent settings domains (ADR-0022)."""

import hashlib
import os
import stat
import uuid
from pathlib import Path


class DiskConflict(RuntimeError):
    pass


class AtomicWriteFailure(OSError):
    """Whether replacement may have happened is independent of the errno."""

    def __init__(self, save_state):
        super().__init__("configuration_write_failed")
        self.save_state = save_state


def read_bytes(path: Path):
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return None, None
    with os.fdopen(fd, "rb") as source:
        info = os.fstat(source.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size > 1024 * 1024:
            raise ValueError("configuration_unreadable")
        raw = source.read(1024 * 1024 + 1)
        if len(raw) > 1024 * 1024:
            raise ValueError("configuration_unreadable")
    return raw, hashlib.sha256(raw).hexdigest()


def write_atomic(path: Path, data: bytes, expected):
    temporary = path.with_name("." + path.name + "." + uuid.uuid4().hex + ".tmp")
    replacing = replaced = False
    try:
        try:
            fd = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            with os.fdopen(fd, "wb") as target:
                os.fchmod(target.fileno(), 0o600)
                target.write(data)
                target.flush()
                os.fsync(target.fileno())
            if read_bytes(path)[1] != expected:
                raise DiskConflict("external_change")
            # Mark before invoking replace: a lost return edge is not proof
            # that the target was untouched.
            replacing = True
            os.replace(temporary, path)
            replaced = True
            directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            temporary.unlink(missing_ok=True)
    except DiskConflict:
        raise
    except BaseException as exc:
        state = (
            "unknown"
            if replaced or (replacing and not isinstance(exc, Exception))
            else "not_saved"
        )
        if not isinstance(exc, Exception):
            exc.save_state = state
            raise
        raise AtomicWriteFailure(state) from exc
    return hashlib.sha256(data).hexdigest()
