"""The work behind the commands: backup, test, copy off-site, clean up, look at the result.

Each step returns an Event, which is what the alerts, the exit code and the terminal use.
No step may end in a traceback without an alert: a crash is an event as well.
"""

from __future__ import annotations

import logging
import shutil
import tempfile
import time
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path

from . import binlog
from .alerts import Event
from .backup import BackupError, prepare_storage, run_backup
from .binlog import BinlogError
from .config import Config
from .crypto import CryptoError
from .durations import human_duration, human_size, parse_duration
from .lock import StorageLock
from .manifest import (
    Run,
    find_run,
    from_iso,
    is_good,
    is_intact,
    iso,
    list_runs,
    load_state,
    save_state,
    utcnow,
)
from .metrics import write_textfile
from .mysql_recovery_test import run_recovery_test as run_binlog_recovery_test
from .physical import ArchiveError, run_physical_backup
from .physical_test import remove_leftovers as remove_old_copies
from .physical_test import run_physical_test
from .recovery_test import run_recovery_test
from .remote import BinlogStore, Listing, RemoteError, RemoteStore, WalStore
from .remote import remove_leftovers as remove_old_uploads
from .report import write_report
from .restore_test import RestoreTestError, run_restore_test, save_result
from .retention import apply_prune, empty_trash, plan_prune
from .sealed import leftovers, need_key_for, prepare, seal_run, sealer_for, unsealed
from .secrets import mask
from .status import (
    Health,
    check_health,
    mark_missing_files,
    physical_due,
    recovery_test_due,
    remote_test_due,
    restore_test_due,
)
from .tools import ToolError
from .verify import runs_to_reverify, verify_run
from .wal import (
    MOMENT_TEST,
    Archive,
    WalError,
    archive_folder,
    archives,
    check_archive,
    prune_archive,
    receiver_state,
    seal_archive,
)
from .wal import unsealed as unsealed_wal

log = logging.getLogger(__name__)

_FETCH_PREFIX = ".offsite-test-"
_WAL_CHECK = "wal-check"
RECEIVER_START = 30.0


def locked(cfg: Config) -> StorageLock:
    """Take the storage folder for this process and clean up after runs that were killed."""
    prepare_storage(cfg)
    return _CleanLock(cfg)


class _CleanLock(StorageLock):
    def __init__(self, cfg: Config) -> None:
        super().__init__(cfg.backup.storage)
        self.cfg = cfg

    def __enter__(self) -> StorageLock:
        super().__enter__()
        storage = self.cfg.backup.storage
        try:
            empty_trash(storage)
            remove_old_uploads(storage)
            remove_old_copies(storage, storage)
            for path in storage.glob(f"{_FETCH_PREFIX}*"):
                shutil.rmtree(path, ignore_errors=True)
        except OSError as exc:
            log.warning("clean-up: %s", exc)
        return self


def crashed(kind: str, exc: Exception) -> Event:
    log.exception("%s crashed", kind)
    text = mask(f"{type(exc).__name__}: {exc}")
    return Event(kind, False, f"{kind.replace('_', ' ')} crashed", [text])


def _own_runs(cfg: Config) -> list[Run]:
    return list_runs(cfg.backup.storage, source_key=cfg.source.key)


# ----------------------------------------------------------------------------- backup


def do_backup(cfg: Config, kind: str = "logical") -> Event:
    take = run_physical_backup if kind == "physical" else run_backup
    name = "physical backup" if kind == "physical" else "backup"
    try:
        run = take(cfg)
        result = verify_run(run)
    except (BackupError, ToolError) as exc:
        return Event("backup", False, f"{name} could not start", [mask(str(exc))])
    except Exception as exc:
        return crashed("backup", exc)
    details = [
        f"{f['database'] or f['name']}: {human_size(f['size'])} in "
        f"{human_duration(f['duration_s'])}"
        for f in run.files
    ]
    if run.parent_id:
        details.append(f"only what has changed since {run.parent_id}")
    if why := run.data.get("full_because"):
        details.append(f"a full one: {why}")
    details += run.data["errors"] or result["problems"]
    ok = run.ok and result["ok"]
    count = len(run.data["databases"])
    whole = "cluster" if cfg.source.engine == "postgresql" else "server"
    what = f"{count} database(s)"
    if kind == "physical":
        what = f"the whole {whole}, {what}"
    title = f"{name} of {what}, {human_size(run.size_bytes)}" if ok else f"{name} failed"
    return Event("backup", ok, title, details, run_id=run.run_id)


# ----------------------------------------------------------------------------- restore test


def _test_details(result: dict) -> list[str]:
    details = []
    for db in result["databases"]:
        failed = [c for c in db["checks"] if not c["ok"]]
        if failed:
            details += [f"{db['database']} / {c['name']}: {c['detail']}" for c in failed]
        else:
            took = f"restored in {human_duration(db['restore_s'])}, " if "restore_s" in db else ""
            details.append(f"{db['database']}: {took}{len(db['checks'])} checks passed")
    return details


def _test_run(cfg: Config, run: Run) -> dict:
    prepare(cfg)
    need_key_for(run)  # its error says that nothing could be tested, not that something failed
    return run_physical_test(cfg, run) if run.type == "physical" else run_restore_test(cfg, run)


def do_restore_test(cfg: Config, run_id: str | None = None, kind: str = "logical") -> Event:
    run = find_run(_own_runs(cfg), run_id, kind)
    if run is None:
        what = f"no backup {run_id}" if run_id else f"no good {kind} backup to test"
        return Event("restore_test", False, "restore test skipped", [what])
    try:
        result = _test_run(cfg, run)
        save_result(cfg.backup.storage, run, result)
    except (RestoreTestError, ToolError) as exc:
        title = "restore test could not run"
        return Event("restore_test", False, title, [mask(str(exc))], run_id=run.run_id)
    except Exception as exc:
        return crashed("restore_test", exc)
    title = (
        f"backup {run.run_id} restored and checked in {human_duration(result['duration_s'])}"
        if result["ok"]
        else f"restore test of backup {run.run_id} failed"
    )
    return Event("restore_test", result["ok"], title, _test_details(result), run_id=run.run_id)


def _moment_kind(cfg: Config, runs: list[Run]) -> str:
    """Where the next recovery test starts from. Both kinds take turns, unless one has failed."""
    kinds = cfg.moment_kinds or [cfg.log_kind]
    name = MOMENT_TEST if cfg.wal else binlog.MOMENT_TEST
    last = load_state(cfg.backup.storage, cfg.source.key, name) or {}
    before = last.get("kind", "logical")
    if len(kinds) == 1 or (before in kinds and last and not last.get("ok")):
        return before if before in kinds else kinds[0]
    other = next(k for k in kinds if k != before)
    run = find_run(runs, None, other)
    return other if run and binlog.run_mark(run) else before


def do_recovery_test(cfg: Config, run_id: str | None = None, kind: str | None = None) -> Event:
    """Recover a copy to an exact moment, with the WAL or binary log that was received."""
    runs = _own_runs(cfg)
    if run_id and not kind:
        kind = next((r.type for r in runs if r.run_id == run_id), None)
    kind = kind or _moment_kind(cfg, runs)
    run = find_run(runs, run_id, kind)
    if run is None:
        what = f"no backup {run_id}" if run_id else f"no good {kind} backup to start from"
        return Event("restore_test", False, "recovery test skipped", [what])
    test, state = (
        (run_recovery_test, MOMENT_TEST)
        if cfg.wal
        else (run_binlog_recovery_test, binlog.MOMENT_TEST)
    )
    try:
        prepare(cfg)
        need_key_for(run)
        result = test(cfg, run)
        save_state(cfg.backup.storage, cfg.source.key, state, result)
    except (RestoreTestError, ToolError, ArchiveError, WalError, BinlogError) as exc:
        title = "recovery test could not run"
        return Event("restore_test", False, title, [mask(str(exc))], run_id=run.run_id)
    except Exception as exc:
        return crashed("restore_test", exc)
    title = (
        f"recovered to {result['recovered_to_time']} from backup {run.run_id} and "
        f"{human_duration(result['replayed_s'])} of {'WAL' if cfg.wal else 'binary log'}, "
        f"in {human_duration(result['duration_s'])}"
        if result["ok"]
        else f"recovery test from backup {run.run_id} failed"
    )
    return Event("restore_test", result["ok"], title, _test_details(result), run_id=run.run_id)


# ----------------------------------------------------------------------------- encryption


def do_encrypt(
    cfg: Config, run_id: str | None = None, dry_run: bool = False
) -> tuple[list[str], list[str]]:
    """Encrypt what was saved before backup.encryption was set. Returns (what was done, problems).

    The WAL or binary log is included, unless one backup is asked for.
    """
    sealer = sealer_for(cfg)
    done, problems = [], []
    for run in _own_runs(cfg):
        files, left = unsealed(run), leftovers(run)
        if (run_id and run.run_id != run_id) or not (files or left):
            continue
        if not is_intact(run):
            problems.append(f"{run.run_id}: it is not good, so it was left as it is")
            continue
        try:
            if not dry_run:
                seal_run(run, sealer)
            count = len(files) + len(left)
            size = sum(int(f.get("size", 0)) for f in files)
            done.append(f"{run.run_id}: {count} file(s), {human_size(size)}")
        except (CryptoError, OSError) as exc:
            problems.append(f"{run.run_id}: {mask(str(exc))}")
    if run_id:
        return done, problems
    for folder, work, count in _logs(cfg):
        try:
            if number := count(folder) if dry_run else work(folder, sealer):
                done.append(f"{folder.parent.name}: {number} file(s)")
        except (CryptoError, WalError, BinlogError, OSError) as exc:
            problems.append(f"{folder.parent.name}: {mask(str(exc))}")
    return done, problems


def _logs(cfg: Config) -> list[tuple[Path, Callable, Callable]]:
    """The WAL or binary log of this server: (folder, what encrypts it, what counts the rest)."""
    storage, key = cfg.backup.storage, cfg.source.key
    if cfg.binlog:
        name = (binlog.receiver_state(storage, key) or {}).get("server")
        found = (binlog.archive_folder(storage, str(name)), binlog.seal_archive, binlog.unsealed)
    else:
        name = (receiver_state(storage, key) or {}).get("system_identifier")
        found = (archive_folder(storage, str(name)), seal_archive, unsealed_wal)
    return [found] if name and found[0].is_dir() else []


def not_encrypted(cfg: Config) -> list[str]:
    """What `do_encrypt` would still have to do."""
    names = [r.run_id for r in _own_runs(cfg) if unsealed(r) or leftovers(r)]
    return names + [f.parent.name for f, _, count in _logs(cfg) if count(f)]


# ----------------------------------------------------------------------------- off-site


def do_push(cfg: Config, run_id: str | None = None) -> tuple[Event, Listing | None]:
    """Copy every good run that is not off-site yet, or one run."""
    copied: list[Run] = []
    details: list[str] = []
    try:
        store = RemoteStore(cfg)
        listing = store.list()
        runs = _own_runs(cfg)
        if run_id and not any(r.run_id == run_id for r in runs):
            return Event("offsite", False, "off-site copy failed", [f"no run {run_id}"]), None
        for run in store.pending(runs, listing, run_id):
            info = store.push(run)
            copied.append(run)
            details.append(f"{run.run_id}: {human_size(info['size'])} to {store.describe()}")
        if copied:
            listing = store.list()  # what the bucket says now, not what we hope it holds
            there = {r.run_id for r in listing.runs if is_good(r)}
            if lost := [r.run_id for r in copied if r.run_id not in there]:
                raise RemoteError(f"copied, but not found off-site afterwards: {', '.join(lost)}")
    except (RemoteError, CryptoError) as exc:
        return Event("offsite", False, "off-site copy failed", [*details, mask(str(exc))]), None
    except Exception as exc:
        return crashed("offsite", exc), None
    title = f"{len(copied)} backup(s) copied off-site" if copied else "everything is off-site"
    return Event("offsite", True, title, details), listing


def do_remote_test(cfg: Config, kind: str, run_id: str | None = None) -> Event:
    """Fetch the newest off-site copy and restore-test that, not the local files."""
    storage = cfg.backup.storage
    try:
        store = RemoteStore(cfg)
        found = find_run(store.list().runs, run_id, None if run_id else kind)
        if found is None:
            return Event("restore_test", False, "off-site restore test skipped", ["nothing there"])
        temp = Path(tempfile.mkdtemp(prefix=_FETCH_PREFIX, dir=storage))
        try:
            run = store.fetch(found.run_id, temp)
            result = _test_run(cfg, run)
        finally:
            shutil.rmtree(temp, ignore_errors=True)
        save_state(storage, cfg.source.key, f"restore-test.offsite-{run.type}", result)
    except (RemoteError, CryptoError, RestoreTestError, ToolError) as exc:
        return Event("restore_test", False, "off-site restore test could not run", [mask(str(exc))])
    except Exception as exc:
        return crashed("restore_test", exc)
    title = (
        f"off-site copy {run.run_id} fetched, restored and checked"
        if result["ok"]
        else f"restore test of off-site copy {run.run_id} failed"
    )
    return Event("restore_test", result["ok"], title, _test_details(result), run_id=run.run_id)


# ----------------------------------------------------------------------------- clean-up


def do_prune(cfg: Config, dry_run: bool = False) -> tuple[list[str], str | None, list[str]]:
    """Returns (deleted, reason for pausing or None, errors)."""
    if cfg.recovery_test_every:
        name = MOMENT_TEST if cfg.wal else binlog.MOMENT_TEST
        test = load_state(cfg.backup.storage, cfg.source.key, name)
        if test and not test.get("ok"):
            return [], "the last recovery test failed; nothing deleted", []
    runs = list_runs(cfg.backup.storage, include_partial=True)
    # Never trust a manifest alone: a kept run whose files are gone is not a backup.
    mark_missing_files(runs)
    plan = plan_prune(runs, cfg.retention_for, utcnow())
    deleted, errors = apply_prune(plan, dry_run=dry_run)
    return deleted, plan.paused, errors


def do_wal_prune(cfg: Config, dry_run: bool = False) -> tuple[int, list[str]]:
    """Delete WAL or binary log from before the oldest backup. Returns (files deleted, errors)."""
    storage = cfg.backup.storage
    runs = list_runs(storage)
    count, errors = 0, []
    for folder, prune in [
        *((f, prune_archive) for f in archives(storage)),
        *((f, binlog.prune_archive) for f in binlog.archives(storage)),
    ]:
        done, reason, failed = prune(folder, runs, dry_run)
        if reason:
            log.info("%s %s: %s", folder.parent.name, folder.name, reason)
        count += done
        errors += failed
    return count, errors


def log_name(cfg: Config) -> str:
    return "piece(s) of binary log" if cfg.binlog else "WAL file(s)"


def do_remote_wal_prune(cfg: Config, dry_run: bool = False) -> tuple[int, list[str]]:
    """Like do_wal_prune, for the off-site copy of what this server wrote."""
    if cfg.binlog:
        return _do_remote_binlog_prune(cfg, dry_run)
    state = receiver_state(cfg.backup.storage, cfg.source.key) or {}
    folder = archive_folder(cfg.backup.storage, str(state.get("system_identifier")))
    if not cfg.wal or not folder.is_dir():
        return 0, []
    try:
        store = WalStore(cfg, folder)
        runs = store.store.list(all_sources=True).runs
        return store.prune(runs, Archive(folder).size, dry_run), []
    except (RemoteError, CryptoError) as exc:
        return 0, [mask(str(exc))]


def _do_remote_binlog_prune(cfg: Config, dry_run: bool) -> tuple[int, list[str]]:
    state = binlog.receiver_state(cfg.backup.storage, cfg.source.key) or {}
    folder = binlog.archive_folder(cfg.backup.storage, str(state.get("server")))
    if not folder.is_dir():
        return 0, []
    try:
        store = BinlogStore(cfg, folder)
        return store.prune(store.store.list(all_sources=True).runs, dry_run), []
    except (RemoteError, CryptoError) as exc:
        return 0, [mask(str(exc))]


def do_remote_prune(cfg: Config, listing: Listing | None = None, dry_run: bool = False):
    """Like do_prune, for the off-site copies."""
    try:
        store = RemoteStore(cfg)
        return store.prune(listing or store.list(), utcnow(), dry_run)
    except RemoteError as exc:
        return [], None, [mask(str(exc))]


# ----------------------------------------------------------------------------- full cycle


def publish(cfg: Config, health: Health) -> list[str]:
    """Write the report and the metrics file. A broken report must not hide a good backup."""
    errors = []
    jobs: list[tuple[str, Path | None, Callable[[Path], None]]] = [
        (
            "report",
            cfg.schedule.report_path,
            lambda path: write_report(health, path, cfg.alerts.label),
        ),
        ("metrics file", cfg.metrics.textfile, lambda path: write_textfile(cfg, health, path)),
    ]
    for name, path, write in jobs:
        if path:
            try:
                write(path)
            except OSError as exc:
                log.error("%s: %s", name, exc)
                errors.append(f"{name} could not be written: {exc}")
    return errors


def _receiving(cfg: Config, seconds: float = RECEIVER_START) -> bool:
    """The log goes on only from backups made after receiving began; that may be just now."""
    deadline = time.monotonic() + seconds
    while True:
        look = receiver_state if cfg.wal else binlog.receiver_state
        state = look(cfg.backup.storage, cfg.source.key) or {}
        seen = from_iso(state.get("covered_seen_at"))
        if seen and utcnow() - seen < parse_duration(cfg.log.max_lag):
            return True
        if time.monotonic() > deadline:
            return False
        time.sleep(0.5)


def _reverify_wal(cfg: Config, every: timedelta) -> list[list[str]]:
    """Read the whole archive again when that is due. A damaged file then counts as missing."""
    if not cfg.log:
        return []
    storage, key = cfg.backup.storage, cfg.source.key
    last = from_iso((load_state(storage, key, _WAL_CHECK) or {}).get("finished_at"))
    if last and utcnow() - last < every:
        return []
    found = [problems for f in archives(storage) if (problems := check_archive(f))]
    found += [p for f in binlog.archives(storage) if (p := binlog.check_archive(f))]
    save_state(storage, key, _WAL_CHECK, {"finished_at": iso(utcnow()), "problems": sum(found, [])})
    return found


def do_cycle(cfg: Config) -> Event:
    details: list[str] = []
    events: list[Event] = []

    def note(event: Event, always: bool = False) -> None:
        events.append(event)
        details.append(("✓ " if event.ok else "✗ ") + event.title)
        if always or not event.ok:
            details.extend(f"   {d}" for d in event.details)

    # First of all, because after a new physical backup there is hardly any WAL left to test.
    recovery_tested = False
    if cfg.log:
        health = check_health(cfg)
        if recovery_test_due(cfg, health) and health.wal.since and not health.wal.missing:
            note(do_recovery_test(cfg), always=True)
            recovery_tested = True

    fresh: set[str] = set()
    for kind in cfg.kinds:
        health = check_health(cfg)
        wal = health.wal if cfg.log_kind == "physical" else None
        if kind == "physical" and not physical_due(cfg, health.kinds[kind], wal=wal):
            continue
        if health.wal and (cfg.binlog or kind == "physical") and not _receiving(cfg):
            details.append(
                f"! no {health.wal.title} is being received, so this backup will be of no use "
                "for recovery to any moment"
            )
        event = do_backup(cfg, kind)
        note(event)
        if event.ok:
            fresh.add(kind)

    if cfg.backup.reverify_every:
        every = parse_duration(cfg.backup.reverify_every)
        for run in runs_to_reverify(_own_runs(cfg), every, utcnow()):
            result = verify_run(run)
            if not result["ok"]:
                title = f"older backup {run.run_id} is damaged"
                note(Event("verify", False, title, result["problems"]))
        for problems in _reverify_wal(cfg, every):
            title = "binary log" if cfg.binlog else "WAL"
            note(Event("verify", False, f"{title} in the archive is damaged", problems))

    for kind in sorted(fresh):
        if restore_test_due(cfg, check_health(cfg).kinds[kind]):
            note(do_restore_test(cfg, kind=kind), always=True)
    if cfg.log and fresh & {"physical", "logical" if cfg.binlog else ""} and not recovery_tested:
        if recovery_test_due(cfg, check_health(cfg)):
            note(do_recovery_test(cfg), always=True)

    listing = None
    if cfg.remote:
        event, listing = do_push(cfg)
        note(event)
        for kind in cfg.kinds:
            if event.ok and remote_test_due(cfg, check_health(cfg).kinds[kind]):
                note(do_remote_test(cfg, kind), always=True)

    deleted, paused, errors = do_prune(cfg)
    if deleted:
        details.append(f"✓ pruned {len(deleted)} old backup(s)")
    if paused:
        details.append(f"! pruning paused: {paused}")
    elif cfg.physical or cfg.binlog:
        old, wal_errors = do_wal_prune(cfg)
        errors += wal_errors
        if old:
            details.append(f"✓ deleted {old} old {log_name(cfg)}")
    # Off-site copies are deleted only when nothing at all is wrong: they may be all that is left.
    everything_fine = all(e.ok for e in events) and not paused and check_health(cfg).ok
    if cfg.remote and cfg.remote.prune and listing and everything_fine:
        gone, remote_paused, remote_errors = do_remote_prune(cfg, listing)
        errors += remote_errors
        if gone:
            details.append(f"✓ pruned {len(gone)} off-site backup(s)")
        if remote_paused:
            details.append(f"! off-site pruning paused: {remote_paused}")
        else:
            old, wal_errors = do_remote_wal_prune(cfg)
            errors += wal_errors
            if old:
                details.append(f"✓ deleted {old} old off-site {log_name(cfg)}")

    health = check_health(cfg)
    errors += publish(cfg, health)
    details += [f"! {e}" for e in errors]
    told = "\n".join(details)
    details += [f"! {p}" for p in health.problems if p not in told]
    ok = health.ok and not errors and all(e.ok for e in events)
    title = "backup cycle completed" if ok else "backup cycle has problems"
    run_id = next((e.run_id for e in events if e.run_id), None)
    return Event("cycle", ok, title, details, run_id=run_id)
