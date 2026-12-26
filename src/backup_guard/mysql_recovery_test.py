"""The restore test for the binary log: recover everything to one exact position and compare.

1. Take a consistent snapshot of the server, write down its position in the binary log and what
   every table holds.
2. Wait until the log up to there has arrived.
3. Load the newest backup into the scratch server and replay the log to that position.
4. Compare every table with what was written down, and drop everything again.

This uses the same plan and the same replay as `backup-guard restore-server --to-position`.

From a physical backup, step 3 needs no scratch server: the copy itself is started.

The databases keep their names here, so the scratch server must have none of its own. A database
called backup_guard_recovery notes what this test has created. If the test is killed, the next one
drops exactly that.
"""

from __future__ import annotations

import logging
import time
from typing import Any

from .binlog import BinlogError, Position, archive_folder, receiver_state, run_mark
from .binlog_replay import Goal
from .config import Config
from .durations import human_duration, parse_duration
from .engine import engine_for
from .manifest import Run, from_iso, iso, utcnow
from .mysql import MySQL, explain, mysql_errors
from .mysql_moment import compare, record_moment, user_databases
from .mysql_recovery import MARKER, Plan, check_target, make_plan, recover, replay
from .mysqltools import Endpoint, query, quote
from .physical import ArchiveError
from .restore_test import RestoreTestError, _check, log_checks, scratch_server
from .tools import ToolError

log = logging.getLogger(__name__)

ARRIVAL = 120.0


def _takes_part(name: str, run: Run) -> bool:
    """Databases that were created since the backup come with the log."""
    info = run.data["binlog"]
    dumped = name in [f["database"] for f in run.files if f.get("binlog")]
    return dumped or bool(info.get("all_databases")) and name not in info.get("left_out", [])


def _wait_for(cfg: Config, position: Position, seconds: float) -> None:
    deadline = time.monotonic() + seconds
    while True:
        state = receiver_state(cfg.backup.storage, cfg.source.key) or {}
        if text := state.get("position"):
            file, _, offset = text.rpartition(":")
            if position <= Position.of(file, int(offset)):
                return
        if time.monotonic() > deadline:
            raise RestoreTestError(
                f"the binary log up to {position} has not arrived within "
                f"{human_duration(seconds)}: "
                + (state.get("error") or "is `backup-guard receive-binlog` or `schedule` running?")
            )
        time.sleep(0.5)


class Claim:
    """The databases on the scratch server that belong to this test."""

    def __init__(self, server: Endpoint) -> None:
        self.server = server

    def add(self, name: str) -> None:
        """Write a name down before the database is created."""
        with self.server.connect() as conn:
            query(conn, "set session sql_log_bin = 0")
            query(conn, f"create database if not exists {MARKER}")
            query(conn, f"create table if not exists {MARKER}.created (name varchar(64) binary)")
            query(conn, f"insert into {MARKER}.created values (%s)", name)  # noqa: S608

    def drop(self) -> None:
        """Drop them, also those of a test that was killed."""
        with self.server.connect() as conn:
            if MARKER not in user_databases(conn):
                return
            query(conn, "set session sql_log_bin = 0, foreign_key_checks = 0")
            try:
                names = [row[0] for row in query(conn, f"select name from {MARKER}.created")]  # noqa: S608
            except mysql_errors():  # killed before the table was there
                names = []
            for name in dict.fromkeys(names):
                query(conn, f"drop database if exists {quote(name)}")
            query(conn, f"drop database {MARKER}")


def _compare(server: Endpoint, moment: dict[str, Any], names: list[str]) -> list[dict[str, Any]]:
    results = []
    for name in names:
        recorded = moment["databases"][name]
        count, left_out = len(recorded["tables"]), recorded["left_out"]
        try:
            with server.connect(name) as conn:
                off = compare(conn, name, recorded)
        except mysql_errors() as exc:
            off = [explain(exc)]
        if off:
            more = f"; and {len(off) - 5} more" if len(off) > 5 else ""
            check = _check("same data", False, "; ".join(off[:5]) + more)
        else:
            detail = f"{count} table(s) with the same rows as on the server"
            check = _check("same data", True, detail + (f", {left_out} left out" * bool(left_out)))
        results.append({"database": name, "ok": check["ok"], "checks": [check]})
    return results


def _recover(
    cfg: Config, plan: Plan, moment: dict[str, Any], server: Endpoint, claim: Claim
) -> list[dict[str, Any]]:
    checks = [_check("binary log", True, plan.lines[0])]
    databases: list[dict[str, Any]] = []
    limit = parse_duration(cfg.restore_test.timeout).total_seconds()
    t0 = time.monotonic()
    try:
        done = recover(plan, server, before_create=claim.add, timeout=limit)
        took = human_duration(time.monotonic() - t0)
        detail = f"stopped at {plan.goal} after {took}"
        if done.views:
            detail += f"; {len(done.views)} view(s) read from databases that are not in the backup"
        checks.append(_check("recovery", True, detail))
        databases = _compare(server, moment, list(moment["databases"]))
    except (BinlogError, ToolError, mysql_errors()) as exc:
        text = explain(exc) if isinstance(exc, mysql_errors()) else str(exc)
        checks.append(_check("recovery", False, text.strip()[-800:]))
    whole = {"database": "whole server", "ok": all(c["ok"] for c in checks), "checks": checks}
    return [whole, *databases]


def _recover_copy(cfg: Config, plan: Plan, moment: dict[str, Any]) -> list[dict[str, Any]]:
    """The same with a physical backup, on a server of our own."""
    from .mysql_physical_test import started_copy

    checks = [_check("binary log", True, plan.lines[0])]
    databases: list[dict[str, Any]] = []
    t0 = time.monotonic()
    try:
        with started_copy(cfg, plan.run) as server:
            replay(plan, server.endpoint)
            detail = f"stopped at {plan.goal} after {human_duration(time.monotonic() - t0)}"
            checks.append(_check("recovery", True, detail))
            databases = _compare(server.endpoint, moment, list(moment["databases"]))
    except (ArchiveError, BinlogError, ToolError, mysql_errors()) as exc:
        text = explain(exc) if isinstance(exc, mysql_errors()) else str(exc)
        checks.append(_check("recovery", False, text.strip()[-800:]))
    whole = {"database": "whole server", "ok": all(c["ok"] for c in checks), "checks": checks}
    return [whole, *databases]


def scratch_for_recovery(cfg: Config, engine: MySQL) -> Endpoint:
    """The scratch server, if it can be used for this. Raises RestoreTestError."""
    if not cfg.restore_test or not cfg.restore_test.enabled:
        raise RestoreTestError("the recovery test needs restore_test with a scratch server")
    server = scratch_server(cfg, engine)
    # allow_same_server is good enough for copies under other names, but not for this.
    if engine.same_server(engine.identity(engine.source(cfg.source)), engine.identity(server)):
        raise RestoreTestError("the recovery test never runs on the server that is backed up")
    return server


def run_recovery_test(cfg: Config, run: Run, arrival: float = ARRIVAL) -> dict[str, Any]:
    """Raises RestoreTestError when the test cannot be done; that says nothing about the log."""
    if cfg.binlog is None:
        raise RestoreTestError("binlog is not configured")
    mark = run_mark(run)
    if mark is None:
        raise RestoreTestError(f"backup {run.run_id} does not know its position in the binary log")
    engine = engine_for(cfg.source.engine)
    whole = run.type == "physical"
    server = None if whole else scratch_for_recovery(cfg, engine)
    claim = Claim(server) if server else None
    started = utcnow()
    log.info("recovery test of %s and the binary log after it", run.run_id)
    try:
        if claim:
            claim.drop()
        source = engine.source(cfg.source)
        with source.connect() as conn:
            there = user_databases(conn)
        moment = record_moment(cfg, source, [name for name in there if _takes_part(name, run)])
    except mysql_errors() as exc:
        raise RestoreTestError(f"cannot prepare the test: {explain(exc)}") from exc
    goal = Goal(position=Position.of(moment["file"], moment["position"]))
    _wait_for(cfg, goal.position, arrival)
    try:
        plan = make_plan(run, archive_folder(cfg.backup.storage, mark.server), goal)
        try:
            if server:
                check_target(plan, engine, server)
        except BinlogError as exc:
            raise RestoreTestError(str(exc)) from exc
        except mysql_errors() as exc:
            raise RestoreTestError(f"cannot use the scratch server: {explain(exc)}") from exc
        databases = (
            _recover(cfg, plan, moment, server, claim)
            if server
            else _recover_copy(cfg, plan, moment)
        )
    except BinlogError as exc:
        check = _check("binary log", False, str(exc))
        databases = [{"database": "whole server", "ok": False, "checks": [check]}]
    finally:
        try:
            if claim:
                claim.drop()
        except mysql_errors() as exc:
            log.warning("cannot clean up the scratch server: %s", explain(exc))
    log_checks(databases)
    finished = utcnow()
    since = (from_iso(moment["at"]) - run.started_at).total_seconds()
    return {
        "run_id": run.run_id,
        "type": "binlog",
        "kind": run.type,
        "source": run.data.get("source"),
        "started_at": iso(started),
        "finished_at": iso(finished),
        "duration_s": round((finished - started).total_seconds(), 1),
        "recovered_to": str(goal),
        "recovered_to_time": moment["at"],
        "replayed_s": max(0, round(since)),
        "target": server.describe() if server else f"temporary {engine.title}",
        "ok": all(d["ok"] for d in databases),
        "databases": databases,
    }
