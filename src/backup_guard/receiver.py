"""What receiving WAL and receiving a binary log have in common: go on, whatever happens."""

from __future__ import annotations

import fcntl
import logging
import threading
import time
import uuid
from abc import ABC, abstractmethod
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from .config import Config
from .manifest import iso, save_state, utcnow
from .secrets import mask

log = logging.getLogger(__name__)

MEASURE_EVERY = 5.0
LONGEST_PAUSE = 60.0


class AnotherReceiver(Exception):
    """Someone else is receiving into this archive."""


@contextmanager
def receiver_lock(folder: Path) -> Iterator[str]:
    """Hold the archive. Gives the name that it has on the server.

    Whoever holds the lock and finds that name there knows that it is a receiver of its own that
    was left over, also when it ran in another container.
    """
    with (folder / ".receiver.lock").open("a+") as fh:
        try:
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise AnotherReceiver(f"another process is receiving into {folder}") from None
        fh.seek(0)
        if not (name := fh.read().strip()):
            name = uuid.uuid4().hex[:12]
            fh.write(name)
            fh.flush()
        yield name


class Receiver(ABC):
    title: str  # what it receives, for messages
    state_name: str
    expected: tuple[type[Exception], ...]  # errors that explain themselves

    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.storage = cfg.backup.storage
        self.state: dict[str, Any] = {"error": None}
        self._saving = threading.Lock()

    def run(self, stop: threading.Event) -> None:
        """Receive until told to stop. Every error is written down and tried again."""
        pause = 1.0
        while not stop.is_set():
            began = time.monotonic()
            try:
                self._receive(stop)
                error = None
            except AnotherReceiver as exc:
                log.warning("%s: %s; trying again in a minute", self.title, exc)
                stop.wait(LONGEST_PAUSE)
                continue
            except self.expected as exc:
                error = mask(self.explain(exc)).strip()
            except Exception as exc:  # this must go on, whatever happens
                log.exception("%s receiver", self.title)
                error = mask(f"{type(exc).__name__}: {exc}")
            if error and not stop.is_set():
                log.error("%s: %s", self.title, error)
                self._save(error=error[-600:])
            if time.monotonic() - began > LONGEST_PAUSE:
                pause = 1.0
            stop.wait(pause)
            pause = min(pause * 2, LONGEST_PAUSE)

    @abstractmethod
    def _receive(self, stop: threading.Event) -> None:
        """One connection to the server, until it ends or we are told to stop."""

    def explain(self, exc: Exception) -> str:
        return str(exc)

    def _save(self, **news: object) -> None:
        with self._saving:
            self.state.update(news, updated_at=iso(utcnow()))
            try:
                save_state(self.storage, self.cfg.source.key, self.state_name, self.state)
            except OSError as exc:  # a full disk: `check` will notice that the state gets old
                log.error("%s: cannot write the state: %s", self.title, exc)


@contextmanager
def receiving(cfg: Config) -> Iterator[threading.Thread | None]:
    """Receive in the background, for `schedule`. Nothing happens unless it is configured."""
    receiver = receiver_for(cfg)
    if receiver is None:
        yield None
        return
    stop = threading.Event()
    thread = threading.Thread(target=receiver.run, args=(stop,), name="receiver", daemon=True)
    thread.start()
    try:
        yield thread
    finally:
        stop.set()
        thread.join(timeout=30)


def receiver_for(cfg: Config) -> Receiver | None:
    if cfg.wal:
        from .wal_receiver import WalReceiver

        return WalReceiver(cfg)
    if cfg.binlog:
        from .binlog_receiver import BinlogReceiver

        return BinlogReceiver(cfg)
    return None
