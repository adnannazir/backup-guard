"""One run at a time per storage folder."""

from __future__ import annotations

import fcntl
import os
from pathlib import Path
from types import TracebackType


class LockBusy(Exception):
    """Another backup-guard process holds the lock."""


def is_locked(storage: Path) -> bool:
    """True when a backup-guard run is working in this folder right now, or we cannot tell."""
    try:
        with (storage / ".backup-guard.lock").open("a+") as fh:
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return False
    except OSError:
        return True


class StorageLock:
    def __init__(self, storage: Path) -> None:
        self.path = storage / ".backup-guard.lock"
        self._fh = None

    def __enter__(self) -> StorageLock:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = self.path.open("a+")
        try:
            fcntl.flock(self._fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            self._fh.close()
            self._fh = None
            raise LockBusy(f"another backup-guard run is using {self.path.parent}") from exc
        self._fh.seek(0)
        self._fh.truncate()
        self._fh.write(f"{os.getpid()}\n")
        self._fh.flush()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if self._fh:
            fcntl.flock(self._fh, fcntl.LOCK_UN)
            self._fh.close()
            self._fh = None
