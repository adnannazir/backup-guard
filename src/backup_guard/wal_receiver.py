"""Receives WAL from the server for as long as it runs: `backup-guard receive-wal`.

pg_receivewal does the receiving. This module starts it, watches it, moves what is finished into
the archive, copies it off-site, and writes down up to which moment everything has arrived.

A replication slot makes the server keep WAL until it has been received, so nothing is lost while
this is down. The price is that the server's disk fills up if it never comes back. That is what
max_slot_wal_keep_size on the server is for: beyond that limit the server lets go, and then
receiving starts anew, with a hole that the next physical backup closes.
"""

from __future__ import annotations

import fcntl
import logging
import signal
import subprocess
import tempfile
import threading
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import IO, Any

import psycopg
from psycopg.conninfo import make_conninfo

from .backup import BackupError, prepare_storage
from .config import Config
from .crypto import CryptoError
from .durations import parse_duration
from .manifest import iso, save_state, utcnow
from .pgtools import (
    Endpoint,
    identify_system,
    server_info,
    source_endpoint,
    tool_major_version,
)
from .remote import RemoteError, WalStore
from .secrets import mask
from .tools import ToolError, find_tool
from .wal import INCOMING, RECEIVER_STATE, WalError, archive_folder, parse_lsn, seal, set_aside

log = logging.getLogger(__name__)

MEASURE_EVERY = 5.0
LONGEST_PAUSE = 60.0

# What the server says when it cannot go on from where the archive ends, now or ever.
_NO_WAY_ON = (
    "has already been removed",
    "is not in this server's history",
    "is ahead of the WAL flush position",
    "invalidated",
    "can no longer get changes",
)


class AnotherReceiver(WalError):
    """Someone else is receiving into this archive."""


@contextmanager
def _receiver_lock(folder: Path) -> Iterator[str]:
    """Hold the archive. Gives the name that this archive has on the server.

    Whoever holds the lock and finds that name there knows that it is a receiver of its own that
    was left over, also when it ran in another container.
    """
    with (folder / ".receiver.lock").open("a+") as fh:
        try:
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise AnotherReceiver(f"another process is receiving WAL into {folder}") from None
        fh.seek(0)
        if not (name := fh.read().strip()):
            name = uuid.uuid4().hex[:12]
            fh.write(name)
            fh.flush()
        yield f"backup-guard wal {name}"


class WalReceiver:
    def __init__(self, cfg: Config) -> None:
        if cfg.wal is None:
            raise WalError("physical.wal is not configured")
        self.cfg = cfg
        self.wal = cfg.wal
        self.storage = cfg.backup.storage
        self.app_name = "backup-guard wal"
        self.source = source_endpoint(cfg.source)
        self.state: dict[str, Any] = {"slot": self.wal.slot, "error": None}
        self._pending: tuple[datetime, datetime, int] | None = None
        self._offsite: WalStore | None = None
        self._offsite_next = 0.0

    # -- the outer loop

    def run(self, stop: threading.Event) -> None:
        """Receive until told to stop. Every error is written down and tried again."""
        pause = 1.0
        while not stop.is_set():
            began = time.monotonic()
            try:
                self._receive(stop)
                error = None
            except AnotherReceiver as exc:
                log.warning("WAL: %s; trying again in a minute", exc)
                stop.wait(LONGEST_PAUSE)
                continue
            except (WalError, ToolError, BackupError, psycopg.Error, OSError) as exc:
                error = mask(str(exc)).strip()
            except Exception as exc:  # this must go on, whatever happens
                log.exception("WAL receiver")
                error = mask(f"{type(exc).__name__}: {exc}")
            if error and not stop.is_set():
                log.error("WAL: %s", error)
                self._save(error=error[-600:])
            if time.monotonic() - began > LONGEST_PAUSE:
                pause = 1.0
            stop.wait(pause)
            pause = min(pause * 2, LONGEST_PAUSE)

    def _save(self, **news: object) -> None:
        self.state.update(news, updated_at=iso(utcnow()))
        try:
            save_state(self.storage, self.cfg.source.key, RECEIVER_STATE, self.state)
        except OSError as exc:  # a full disk: `check` will notice that the state gets old
            log.error("WAL: cannot write the state: %s", exc)

    # -- one connection

    def _receive(self, stop: threading.Event) -> None:
        prepare_storage(self.cfg)
        major, _ = server_info(self.source)
        client = tool_major_version("pg_receivewal")
        if client < major:
            raise WalError(
                f"pg_receivewal {client} cannot receive from a PostgreSQL {major} server"
            )
        system_id, timeline = identify_system(self.source)
        folder = archive_folder(self.storage, system_id)
        (folder / INCOMING).mkdir(mode=0o700, parents=True, exist_ok=True)
        with _receiver_lock(folder) as self.app_name:
            self.state.update(system_identifier=system_id, timeline=timeline)
            with self.source.connect() as conn:
                if not self._prepare_slot(conn):
                    self._begin_again(conn, folder, "the server has dropped WAL of our slot")
                said = self._session(conn, folder, stop)
                if stop.is_set():
                    return
                if any(text in said for text in _NO_WAY_ON):
                    self._begin_again(conn, folder, said)
                    return
            raise WalError(said or "pg_receivewal ended")

    def _slot(self, conn: psycopg.Connection) -> Any:
        return conn.execute(
            "select s.slot_type, s.active_pid, s.wal_status, a.application_name"
            " from pg_replication_slots s left join pg_stat_activity a on a.pid = s.active_pid"
            " where s.slot_name = %s",
            (self.wal.slot,),
        ).fetchone()

    def _prepare_slot(self, conn: psycopg.Connection) -> bool:
        """Make sure that the slot is there and free. False when its WAL is lost."""
        found = self._slot(conn)
        if found is None:
            self._create_slot(conn)
            return True
        kind, active_pid, wal_status, app_name = found
        if kind != "physical":
            raise WalError(f"slot {self.wal.slot} is a logical one; set physical.wal.slot")
        if active_pid:
            if app_name != self.app_name:
                raise WalError(
                    f"slot {self.wal.slot} is in use by {app_name or 'someone else'}; another "
                    "backup-guard for this server needs its own name in physical.wal.slot"
                )
            # We hold the lock, so this is a pg_receivewal whose parent was killed.
            log.warning("WAL: ending a receiver that was left over")
            conn.execute("select pg_terminate_backend(%s)", (active_pid,))
            deadline = time.monotonic() + 30
            while (row := self._slot(conn)) and row[1]:
                if time.monotonic() > deadline:
                    raise WalError(f"slot {self.wal.slot} does not become free")
                time.sleep(0.2)
        return wal_status != "lost"

    def _create_slot(self, conn: psycopg.Connection) -> None:
        conn.execute("select pg_create_physical_replication_slot(%s, true)", (self.wal.slot,))
        log.info("WAL: created replication slot %s", self.wal.slot)

    def _begin_again(self, conn: psycopg.Connection, folder: Path, why: str) -> None:
        """Nothing can be added to the end of the archive. Start at the server's position."""
        log.error("WAL: cannot go on after the last file, starting anew: %s", why)
        set_aside(folder)
        deadline = time.monotonic() + 30
        while (row := self._slot(conn)) and row[1] and time.monotonic() < deadline:
            time.sleep(0.2)
        if row:
            conn.execute("select pg_drop_replication_slot(%s)", (self.wal.slot,))
        self._create_slot(conn)
        self._pending = None
        self._save(began_again_at=iso(utcnow()), began_again_because=why[-300:])

    def _session(self, conn: psycopg.Connection, folder: Path, stop: threading.Event) -> str:
        """Run pg_receivewal until it ends or we are told to stop. Returns what it said."""
        with tempfile.TemporaryFile() as errors:
            proc = self._start(folder, errors)
            log.info("WAL: receiving into %s", folder)
            next_measure = 0.0
            try:
                while proc.poll() is None and not stop.wait(0.5):
                    self._tidy(folder)
                    if time.monotonic() >= next_measure:
                        self._measure(conn)
                        next_measure = time.monotonic() + MEASURE_EVERY
                    self._copy_offsite(folder, stop)
            finally:
                if proc.poll() is None:
                    proc.send_signal(signal.SIGINT)
                    try:
                        proc.wait(timeout=20)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait()
                self._tidy(folder)
            errors.seek(0)
            return mask(errors.read()[-4000:].decode(errors="replace")).strip()

    def _start(self, folder: Path, errors: IO[bytes]) -> subprocess.Popen:
        named = make_conninfo(self.source.conninfo, application_name=self.app_name)
        endpoint = Endpoint(named, self.source.password)
        args = [
            find_tool("pg_receivewal"),
            "--no-password",
            "--no-loop",
            # Everything is on our disk before the server hears that we have it.
            "--synchronous",
            "-d",
            endpoint.conninfo,
            "-D",
            str(folder / INCOMING),
            f"--slot={self.wal.slot}",
            f"--compress={self.wal.compress}",
        ]
        return subprocess.Popen(
            args,
            env=endpoint.env(),
            stdin=subprocess.DEVNULL,
            stdout=errors,
            stderr=errors,
        )

    # -- while it runs

    def _tidy(self, folder: Path) -> None:
        _, problems = seal(folder)
        if problems:
            self._save(damaged=problems[-1])

    def _measure(self, conn: psycopg.Connection) -> None:
        """Find out up to which moment everything has arrived.

        The slot tells how far we have confirmed. When it has passed the position that the server
        had at some earlier moment, then all WAL up to that moment is on our disk.
        """
        # The time comes first and on its own: a transaction that got its time before `now` has
        # written its commit before the position is read.
        now = conn.execute("select clock_timestamp()").fetchone()[0]
        position, confirmed, behind = conn.execute(
            """
            select here, s.restart_lsn, pg_wal_lsn_diff(here, s.restart_lsn)
            from (select case when pg_is_in_recovery()
                         then coalesce(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn())
                         else pg_current_wal_insert_lsn() end as here) p
            left join pg_replication_slots s on s.slot_name = %s
            """,
            (self.wal.slot,),
        ).fetchone()
        if position is None or confirmed is None:
            return
        reached = parse_lsn(confirmed)
        news: dict[str, object] = {"error": None, "behind_bytes": max(0, int(behind))}
        if reached >= parse_lsn(position):
            self._pending = (now, utcnow(), parse_lsn(position))
        if self._pending and reached >= self._pending[2]:
            at, seen, lsn = self._pending
            news |= {"covered_until": iso(at), "covered_seen_at": iso(seen), "covered_lsn": lsn}
            self._pending = None
        if self._pending is None:
            self._pending = (now, utcnow(), parse_lsn(position))
        self._save(**news)

    def _copy_offsite(self, folder: Path, stop: threading.Event) -> None:
        """Copy what is new. A failure here must never stop the receiving."""
        if not self.cfg.remote or time.monotonic() < self._offsite_next:
            return
        try:
            if self._offsite is None:
                self._offsite = WalStore(self.cfg, folder)
            every = parse_duration(self.wal.offsite_every)
            # One file at a time, so that receiving is looked after in between.
            if self._offsite.push_next(every):
                self._save(offsite_at=iso(utcnow()), offsite_error=None)
            else:
                if self.state.get("offsite_error"):
                    self._save(offsite_error=None)
                self._offsite_next = time.monotonic() + 1
        except (RemoteError, CryptoError, OSError) as exc:
            log.error("WAL off-site: %s", mask(str(exc)))
            self._save(offsite_error=mask(str(exc))[-300:])
            self._offsite = None
            self._offsite_next = time.monotonic() + timedelta(minutes=1).total_seconds()


@contextmanager
def receiving(cfg: Config) -> Iterator[threading.Thread | None]:
    """Receive in the background, for `schedule`. Nothing happens unless physical.wal is set."""
    if cfg.wal is None:
        yield None
        return
    stop = threading.Event()
    receiver = WalReceiver(cfg)
    thread = threading.Thread(target=receiver.run, args=(stop,), name="wal", daemon=True)
    thread.start()
    try:
        yield thread
    finally:
        stop.set()
        thread.join(timeout=30)
