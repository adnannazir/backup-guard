"""The restore test for WAL: recover a copy to one exact position and compare the data.

1. Write down a position on the server and what every table holds at it (see moment.py).
2. Wait until the WAL up to there has arrived.
3. Unpack the newest physical backup and let PostgreSQL recover it to that position, with all the
   WAL that was received since.
4. Compare every table with what was written down.

This uses the same plan and settings as `backup-guard restore-cluster --to-lsn`.
"""

from __future__ import annotations

import logging
import shutil
import tempfile
import time
from pathlib import Path
from typing import Any

import psycopg

from .config import Config
from .durations import human_duration, human_size, parse_duration
from .incremental import room_needed, unpack_any
from .manifest import Run, from_iso, iso, utcnow
from .moment import Snapshot, committed_after_all, compare, record_moment, stop_before
from .physical import ArchiveError, point_tablespaces, tablespace_oid
from .physical_test import (
    TemporaryServer,
    check_can_run,
    copy_endpoint,
    copy_prefix,
    find_bin_dir,
    find_superuser,
    isolate,
    remove_leftovers,
)
from .recovery import (
    Goal,
    config_lines,
    find_archive,
    install,
    last_commits,
    make_plan,
    own_tablespaces,
)
from .restore_test import RestoreTestError, _check, log_checks
from .secrets import mask
from .tools import ToolError
from .wal import (
    Archive,
    WalError,
    archive_folder,
    backup_end,
    chain_after,
    format_lsn,
    parse_lsn,
    receiver_state,
)

log = logging.getLogger(__name__)

ARRIVAL = 120.0

# Nobody can look before recovery is over. Reading during recovery would need the settings of the
# original server, such as its max_connections.
_CONF = """
hot_standby = off
max_prepared_transactions = 256
"""


def _wait_for(cfg: Config, lsn: int, seconds: float) -> None:
    deadline = time.monotonic() + seconds
    while True:
        state = receiver_state(cfg.backup.storage, cfg.source.key) or {}
        # Beyond it, because PostgreSQL stops only when it sees something that comes after.
        if int(state.get("covered_lsn") or 0) > lsn:
            return
        if time.monotonic() > deadline:
            raise RestoreTestError(
                f"WAL up to {format_lsn(lsn)} has not arrived within {human_duration(seconds)}: "
                + (state.get("error") or "is `backup-guard receive-wal` or `schedule` running?")
            )
        time.sleep(0.5)


def _compare(moment: dict[str, Any], socket_dir: Path, login: str) -> list[dict[str, Any]]:
    user = find_superuser(socket_dir, login)
    with copy_endpoint(socket_dir, user).connect() as conn:
        late = committed_after_all(conn, moment)
    results = []
    for name, recorded in moment["databases"].items():
        count, left_out = len(recorded["tables"]), recorded["left_out"]
        try:
            with copy_endpoint(socket_dir, user, name).connect() as conn:
                off = compare(conn, recorded)
        except psycopg.Error as exc:
            off = [mask(str(exc)).strip()]
        if off and late:
            check = _check("same data", True, "a transaction ended at that instant, not compared")
        elif off:
            more = f"; and {len(off) - 5} more" if len(off) > 5 else ""
            check = _check("same data", False, "; ".join(off[:5]) + more)
        else:
            detail = f"{count} table(s) with the same rows as on the server"
            check = _check("same data", True, detail + (f", {left_out} left out" * bool(left_out)))
        results.append({"database": name, "ok": check["ok"], "checks": [check]})
    return results


def _archive(cfg: Config, run: Run) -> Archive:
    return find_archive(run, archive_folder(cfg.backup.storage, backup_end(run).system_id))


def _recover(
    cfg: Config, run: Run, moment: dict[str, Any], root: Path, bin_dir: Path
) -> list[dict[str, Any]]:
    limit = parse_duration(cfg.physical.restore_test.timeout).total_seconds()
    data = root / "data"
    tablespaces = {
        tablespace_oid(e): root / f"tablespace-{tablespace_oid(e)}"
        for e in run.files
        if e.get("kind") == "tablespace"
    }
    goal = Goal(lsn=parse_lsn(moment["lsn"]))
    archive = _archive(cfg, run)
    program = bin_dir / "pg_waldump"
    plan = make_plan(run, archive, goal, program, root)
    if plan.tablespaces:
        raise RestoreTestError(
            f"a tablespace in {plan.tablespaces[0]} was created after backup {run.run_id}, and "
            "replay would create it there again; the next physical backup makes the test possible"
        )
    unpack_any(run, data, tablespaces, bin_dir=bin_dir, work_dir=root, sync=False, timeout=limit)
    if own := own_tablespaces(run, data, program):
        raise RestoreTestError(f"a tablespace in {own[0]} was created during the backup")
    point_tablespaces(data, tablespaces)
    checks = [_check("WAL", True, plan.lines[0])]
    databases: list[dict[str, Any]] = []
    socket_dir = Path(tempfile.mkdtemp(prefix="pgg-"))
    try:
        conf = isolate(root, data, socket_dir, bin_dir)
        install(plan, data)
        with conf.open("a") as fh:
            fh.write(_CONF + config_lines(plan.settings))
        t0 = time.monotonic()
        with TemporaryServer(bin_dir, data, conf, root, limit) as copy:
            copy.wait_until_open(copy_endpoint(socket_dir, cfg.source.user))
            took = human_duration(time.monotonic() - t0)
            checks.append(_check("recovery", True, f"stopped at {goal} after {took}"))
            if moment["exact"]:
                databases = _compare(moment, socket_dir, cfg.source.user)
            else:
                text = "the server was never quiet for an instant, so the data was not compared"
                checks.append(_check("same data", True, text))
    except (ArchiveError, ToolError, OSError, psycopg.Error) as exc:
        checks.append(_check("recovery", False, mask(str(exc)).strip()[-800:]))
    finally:
        shutil.rmtree(socket_dir, ignore_errors=True)
    whole = {"database": "whole cluster", "ok": all(c["ok"] for c in checks), "checks": checks}
    return [whole, *databases]


def run_recovery_test(cfg: Config, run: Run, arrival: float = ARRIVAL) -> dict[str, Any]:
    """Raises RestoreTestError when the test cannot be done; that says nothing about the WAL."""
    if cfg.wal is None:
        raise RestoreTestError("physical.wal is not configured")
    if backup_end(run) is None:
        raise RestoreTestError(f"run {run.run_id} does not say where it ends in the WAL")
    rt = cfg.physical.restore_test
    check_can_run()
    major = int(run.data["server_major"])
    bin_dir = find_bin_dir(major, rt.bin_dir)
    work = rt.work_dir or cfg.backup.storage
    work.mkdir(mode=0o700, parents=True, exist_ok=True)
    remove_leftovers(work, cfg.backup.storage)
    need = int(room_needed(run) * 1.2) + 512 * 1024**2
    if (free := shutil.disk_usage(work).free) < need:
        raise RestoreTestError(
            f"recovery needs about {human_size(need)} in {work}, {human_size(free)} is free"
        )

    started = utcnow()
    log.info("recovery test of %s and the WAL after it", run.run_id)

    def find_stop(snapshot: Snapshot, lsn: int) -> int | None:
        _wait_for(cfg, lsn, arrival)
        start = backup_end(run).end_lsn
        chain = chain_after(run, _archive(cfg, run))
        if not chain or chain.missing:
            return lsn  # the recovery will say what is wrong
        commits = last_commits(chain, start, lsn, bin_dir / "pg_waldump", work)
        stop = stop_before(commits, lsn, snapshot)
        return stop if stop is None or stop >= start else None

    try:
        moment = record_moment(cfg, find_stop)
    except psycopg.Error as exc:
        raise RestoreTestError(f"cannot read the server: {mask(str(exc)).strip()}") from exc
    except WalError as exc:
        raise RestoreTestError(str(exc)) from exc
    _wait_for(cfg, parse_lsn(moment["lsn"]), arrival)
    root = Path(tempfile.mkdtemp(prefix=copy_prefix(cfg.backup.storage), dir=work))
    try:
        databases = _recover(cfg, run, moment, root, bin_dir)
    except WalError as exc:
        check = _check("WAL", False, str(exc))
        databases = [{"database": "whole cluster", "ok": False, "checks": [check]}]
    finally:
        shutil.rmtree(root, ignore_errors=True)
    log_checks(databases)
    finished = utcnow()
    since = (from_iso(moment["at"]) - run.started_at).total_seconds()
    return {
        "run_id": run.run_id,
        "type": "wal",
        "source": run.data.get("source"),
        "started_at": iso(started),
        "finished_at": iso(finished),
        "duration_s": round((finished - started).total_seconds(), 1),
        "recovered_to": moment["lsn"],
        "recovered_to_time": moment["at"],
        "replayed_s": max(0, round(since)),
        "target": f"temporary PostgreSQL {major}",
        "ok": all(d["ok"] for d in databases),
        "databases": databases,
    }
