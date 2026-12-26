"""Command line: backup-guard <command>.

Exit codes: 0 all good, 1 something failed, 2 bad config or usage, 3 another run holds the lock.
"""

from __future__ import annotations

import json
import logging
import os
import re
import shutil
import signal
import sys
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager, nullcontext
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import click

from . import __version__, mysql_recovery
from .alerts import Event, channels, notify
from .backup import BackupError
from .binlog import BinlogError, Position
from .binlog import covered_until as binlog_covered_until
from .binlog_replay import Goal as ServerGoal
from .config import Config, ConfigError, load_config
from .crypto import CryptoError, generate_key, is_sealed, keyring, open_file
from .cycle import (
    crashed,
    do_backup,
    do_cycle,
    do_encrypt,
    do_prune,
    do_push,
    do_recovery_test,
    do_remote_prune,
    do_remote_test,
    do_remote_wal_prune,
    do_restore_test,
    do_wal_prune,
    locked,
    log_name,
    publish,
)
from .doctor import examine
from .durations import human_size, parse_duration
from .engine import Finding, engine_for
from .incremental import read_chain
from .lock import LockBusy
from .manifest import Run, ancestors, find_run, is_good, list_runs, utcnow
from .metrics import render_metrics, serve
from .mysql_physical import layout, program_for
from .mysql_physical_test import restore_folder
from .physical import ArchiveError
from .receiver import receiver_for, receiving
from .recovery import READABLE_WAL, Goal, choose_run, parse_moment
from .remote import RemoteError, RemoteStore, fetch_binlog, fetch_wal
from .report import render_text, write_report
from .restore import RestoreError, plan_recovery, refuse_bad, restore_cluster, restore_logical
from .retention import delete_run
from .sealed import prepare, sealed_files
from .secrets import MaskFilter, mask
from .status import check_health
from .tools import ToolError
from .verify import verify_run
from .wal import WalError, covered_until, parse_lsn

log = logging.getLogger("backup_guard")

EXIT_OK, EXIT_FAILED, EXIT_CONFIG, EXIT_LOCKED = 0, 1, 2, 3


def _setup_logging(verbose: bool, quiet: bool) -> None:
    level = logging.DEBUG if verbose else logging.WARNING if quiet else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)-7s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stderr,
    )
    for handler in logging.getLogger().handlers:
        handler.addFilter(MaskFilter())


class Ctx:
    def __init__(self, config_path: Path) -> None:
        self.config_path = config_path
        self._cfg: Config | None = None

    @property
    def cfg(self) -> Config:
        if self._cfg is None:
            try:
                self._cfg = load_config(self.config_path)
            except ConfigError as exc:
                click.echo(f"config error: {exc}", err=True)
                sys.exit(EXIT_CONFIG)
            prepare(self._cfg)
        return self._cfg


pass_ctx = click.make_pass_decorator(Ctx)


@click.group(context_settings={"help_option_names": ["-h", "--help"]})
@click.version_option(__version__, prog_name="backup-guard")
@click.option(
    "-c",
    "--config",
    "config_path",
    type=click.Path(path_type=Path),
    default="backup-guard.yml",
    envvar="BACKUP_GUARD_CONFIG",
    show_default=True,
    help="Config file (or set BACKUP_GUARD_CONFIG).",
)
@click.option("-v", "--verbose", is_flag=True, help="Debug logging.")
@click.option("-q", "--quiet", is_flag=True, help="Warnings and errors only.")
@click.pass_context
def main(ctx: click.Context, config_path: Path, verbose: bool, quiet: bool) -> None:
    """PostgreSQL, MySQL, MariaDB and Oracle backups that prove they can be restored."""
    _setup_logging(verbose, quiet)
    # Backups hold everything in your databases: files are for the backup user only.
    os.umask(0o077)
    # Leave through the normal exit, so child processes stop and temporary files are removed.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    ctx.obj = Ctx(config_path)


def _fail(message: str, code: int = EXIT_FAILED) -> None:
    click.echo(mask(message), err=True)
    sys.exit(code)


def _with_lock(cfg: Config, kind: str, work: Callable[[], Event]) -> Event:
    """Do the work while holding the storage folder. Always comes back with an Event."""
    try:
        with locked(cfg):
            return work()
    except LockBusy:
        raise
    except BackupError as exc:
        return Event(kind, False, "could not start", [mask(str(exc))])
    except Exception as exc:
        return crashed(kind, exc)


def _finish(cfg: Config, event: Event, show: bool = True) -> None:
    """Send alerts, print the result, exit. An alert nobody receives is a failure too."""
    errors = notify(cfg.alerts, event)
    if show:
        click.echo(event.text())
    for error in errors:
        click.echo(f"alert not delivered: {error}", err=True)
    sys.exit(EXIT_OK if event.ok and not errors else EXIT_FAILED)


def _busy(exc: LockBusy) -> None:
    _fail(str(exc), EXIT_LOCKED)


@contextmanager
def _storage(cfg: Config) -> Iterator[None]:
    """Hold the storage folder during a command, or exit with a plain message."""
    try:
        with locked(cfg):
            yield
    except LockBusy as exc:
        _busy(exc)
    except BackupError as exc:
        _fail(str(exc))


def _runs(cfg: Config) -> list[Run]:
    return list_runs(cfg.backup.storage, source_key=cfg.source.key)


def _use_identity(_ctx: click.Context, _param: click.Parameter, value: Path | None) -> None:
    keyring.use(value)


identity_option = click.option(
    "--identity",
    type=click.Path(path_type=Path, exists=True, dir_okay=False),
    expose_value=False,
    callback=_use_identity,
    help="File with the age or SSH secret key, for an encrypted backup.",
)

kind_option = click.option(
    "--type",
    "kind",
    type=click.Choice(["logical", "physical"]),
    help="Kind of backup (default: the first one that is configured).",
)


def _kind(cfg: Config, kind: str | None) -> str:
    if kind and kind not in cfg.kinds:
        _fail(f"{kind} backups are not configured", EXIT_CONFIG)
    return kind or cfg.kinds[0]


# --------------------------------------------------------------------------- run, backup


@main.command()
@pass_ctx
def run(ctx: Ctx) -> None:
    """Full cycle: backup, verify, restore test when due, off-site copy, prune, report.

    Use this from cron.
    """
    cfg = ctx.cfg
    try:
        event = _with_lock(cfg, "cycle", lambda: do_cycle(cfg))
    except LockBusy as exc:
        # Without this, a backup that hangs forever would silently stop all the later ones.
        details = ["the previous run is still working, or it hangs"]
        event = Event("cycle", False, "backup skipped, another run is active", details)
        notify(cfg.alerts, event)
        _busy(exc)
    _finish(cfg, event)


@main.command()
@kind_option
@pass_ctx
def backup(ctx: Ctx, kind: str | None) -> None:
    """Take one backup now and verify its files."""
    cfg = ctx.cfg
    kind = _kind(cfg, kind)
    try:
        event = _with_lock(cfg, "backup", lambda: do_backup(cfg, kind))
    except LockBusy as exc:
        _busy(exc)
    _finish(cfg, event)


# --------------------------------------------------------------------------- list, verify


@main.command("list")
@click.option("--remote", is_flag=True, help="List the off-site copies instead.")
@click.option("--json", "as_json", is_flag=True, help="Machine-readable output.")
@pass_ctx
def list_command(ctx: Ctx, remote: bool, as_json: bool) -> None:
    """List backups, oldest first."""
    cfg = ctx.cfg
    if remote:
        try:
            runs = RemoteStore(cfg).list().runs
        except RemoteError as exc:
            _fail(str(exc))
    else:
        runs = _runs(cfg)
    rows = [
        {
            "run_id": r.run_id,
            "type": r.type,
            "incremental_of": r.parent_id,
            "status": "ok" if is_good(r) else ("damaged" if r.ok else r.status),
            "bytes": r.size_bytes,
            "databases": r.data.get("databases"),
            "encrypted": bool(r.data.get("encryption")),
        }
        for r in runs
    ]
    if as_json:
        click.echo(json.dumps(rows, indent=2))
        return
    for row in rows:
        names = ", ".join(row["databases"] or [])
        if row["encrypted"]:
            names = f"{names} (encrypted)".strip()
        kind = "changes" if row["incremental_of"] else row["type"]
        click.echo(
            f"{row['run_id']}  {kind:<8}  {row['status']:<10}  "
            f"{human_size(row['bytes']):>9}  {names}"
        )
    if not rows:
        click.echo("no backups")


@main.command()
@click.argument("run_id", required=False)
@click.option("--all", "all_runs", is_flag=True, help="Verify every backup, not just the newest.")
@click.option("--remote", is_flag=True, help="Download the off-site copy and check that.")
@identity_option
@pass_ctx
def verify(ctx: Ctx, run_id: str | None, all_runs: bool, remote: bool) -> None:
    """Check checksums and readability of a backup (default: the newest)."""
    cfg = ctx.cfg

    def choose(runs: list[Run]) -> list[Run]:
        chosen = (
            runs if all_runs else [r for r in runs if r.run_id == run_id] if run_id else runs[-1:]
        )
        if not chosen:
            _fail("no backup found")
        return chosen

    problems: list[str] = []
    unread = 0
    try:
        if remote:
            store = RemoteStore(cfg)
            targets = choose(store.list().runs)
            for r in targets:
                if is_good(r):
                    found = store.check_contents(r)
                else:
                    known = (r.data.get("verify") or {}).get("problems") or r.data.get("errors")
                    found = known or [r.broken or f"status is {r.status}"]
                problems += [f"{r.run_id}: {p}" for p in found]
        else:
            # A run in progress saves the same manifests, so they take turns.
            with _storage(cfg):
                targets = choose(_runs(cfg))
                for r in targets:
                    result = verify_run(r)
                    found = result["problems"]
                    unread += "not_read" in result
                    if r.broken and not found:
                        found = [r.broken]
                    problems += [f"{r.run_id}: {p}" for p in found]
    except RemoteError as exc:
        _fail(str(exc))
    ok = not problems
    click.echo(f"verified {len(targets)} backup(s): {'ok' if ok else 'PROBLEMS'}")
    if unread:
        click.echo(
            f"  only the checksums of {unread} of them: the secret key is needed to look inside"
        )
    for p in problems:
        click.echo(f"  ! {p}")
    if not ok:
        notify(cfg.alerts, Event("verify", False, "backup verification failed", problems))
    sys.exit(EXIT_OK if ok else EXIT_FAILED)


def _need_log(cfg: Config, wal: bool, binlog: bool) -> None:
    if wal and binlog:
        raise click.UsageError("--wal is for PostgreSQL, --binlog for MySQL and MariaDB")
    if wal and cfg.wal is None:
        _fail("physical.wal is not configured", EXIT_CONFIG)
    if binlog and cfg.binlog is None:
        _fail("binlog is not configured", EXIT_CONFIG)


# --------------------------------------------------------------------------- restore test


@main.command("restore-test")
@click.argument("run_id", required=False)
@kind_option
@click.option("--remote", is_flag=True, help="Fetch the off-site copy and test that.")
@click.option("--wal", is_flag=True, help="PostgreSQL: recover to an exact moment and compare.")
@click.option("--binlog", is_flag=True, help="The same for MySQL and MariaDB.")
@identity_option
@pass_ctx
def restore_test(
    ctx: Ctx, run_id: str | None, kind: str | None, remote: bool, wal: bool, binlog: bool
) -> None:
    """Restore a backup (default: newest good one) in a scratch place and check it.

    With --wal or --binlog: note what the server holds at this moment, recover a copy of the newest
    backup to exactly there with what was received since, and compare every table.
    """
    cfg = ctx.cfg
    exact = wal or binlog
    if exact:
        _need_log(cfg, wal, binlog)
        if remote:
            raise click.UsageError(f"--{'wal' if wal else 'binlog'} needs local backups")
        if wal and kind == "logical":
            raise click.UsageError("--wal needs physical backups")
    if run_id and not kind:
        kind = next((r.type for r in _runs(cfg) if r.run_id == run_id), None)
    if not exact:
        kind = _kind(cfg, kind)
    if kind == "logical" and not cfg.restore_test:
        _fail("restore_test is not configured", EXIT_CONFIG)

    def work() -> Event:
        if exact:
            return do_recovery_test(cfg, run_id, kind)
        if remote:
            return do_remote_test(cfg, kind, run_id)
        return do_restore_test(cfg, run_id, kind)

    try:
        event = _with_lock(cfg, "restore_test", work)
    except LockBusy as exc:
        _busy(exc)
    _finish(cfg, event)


# --------------------------------------------------------------------------- restore


def _choose_run(ctx: Ctx, run_id: str | None, folder: Path | None, kind: str) -> Run:
    if folder:
        found = Run.load(folder.resolve())
        if sealed_files(found) and not keyring and ctx.config_path.is_file():
            ctx.cfg  # noqa: B018 - it may name the file with the secret key
        return found
    cfg = ctx.cfg
    found = find_run(_runs(cfg), run_id, kind)
    if found is None:
        hint = "; `backup-guard fetch` gets an off-site copy" if cfg.remote else ""
        _fail((f"no backup {run_id}" if run_id else f"no good {kind} backup") + hint)
    return found


from_option = click.option(
    "--from",
    "folder",
    type=click.Path(path_type=Path, exists=True, file_okay=False),
    help="Folder of a run, for example one that `backup-guard fetch` made. Needs no config file.",
)
force_option = click.option("--force", is_flag=True, help="Use a backup that is known to be bad.")


@main.command()
@click.argument("run_id", required=False)
@click.option("-d", "--database", required=True, help="Database to take from the backup.")
@click.option(
    "--to", "server", required=True, help="Server to restore to: 'host=... port=... user=...'."
)
@click.option("--as", "new_name", help="Name of the new database (default: the original name).")
@click.option("--password-env", help="Variable that holds the server's password.")
@click.option("-j", "--jobs", type=click.IntRange(1, 64), default=1, show_default=True)
@click.option("--no-owner", is_flag=True, help="Give everything to the connecting user.")
@identity_option
@from_option
@force_option
@pass_ctx
def restore(
    ctx: Ctx,
    run_id: str | None,
    database: str,
    server: str,
    new_name: str | None,
    password_env: str | None,
    jobs: int,
    no_owner: bool,
    folder: Path | None,
    force: bool,
) -> None:
    """Restore one database into a NEW database, and check that everything came back.

    An existing database is never touched: choose another name with --as.
    """
    chosen = _choose_run(ctx, run_id, folder, "logical")
    name = new_name or database
    try:
        endpoint = engine_for(chosen.data.get("engine")).target(server, password_env)
        click.echo(f"restoring {database} from {chosen.run_id} to {endpoint.describe()} as {name}")
        lines = restore_logical(
            chosen, database, endpoint, name, jobs=jobs, keep_owners=not no_owner, force=force
        )
    except (RestoreError, ToolError) as exc:
        _fail(str(exc))
    for line in lines:
        click.echo(f"✓ {line}")


@main.command("restore-cluster")
@click.argument("run_id", required=False)
@click.option(
    "-D",
    "--data-dir",
    required=True,
    type=click.Path(path_type=Path),
    help="New or empty folder for the data directory.",
)
@click.option("--tablespace", "mapping", multiple=True, metavar="OID=FOLDER")
@click.option("--to-time", metavar="TIME", help="Recover to '2026-12-25 14:05:00+01:00'.")
@click.option("--to-lsn", metavar="LSN", help="Recover to a position in the WAL, like 1/6F2A0C8.")
@click.option("--to-name", metavar="NAME", help="Recover to a pg_create_restore_point().")
@click.option("--to-position", metavar="FILE:POS", help="MySQL, MariaDB: recover to a position.")
@click.option("--to-latest", is_flag=True, help="Recover everything that has been received.")
@click.option("--timeline", type=click.IntRange(1), help="Follow this one (default: the newest).")
@click.option("--pause", is_flag=True, help="Stay read-only at that moment, to look around first.")
@click.option(
    "--wal-dir",
    type=click.Path(path_type=Path, exists=True, file_okay=False),
    help="Folder with the WAL (default: the folder `wal` next to the backup).",
)
@click.option(
    "--binlog-dir",
    type=click.Path(path_type=Path, exists=True, file_okay=False),
    help="Folder with the binary log (default: the folder `binlog` next to the backup).",
)
@click.option(
    "--bin-dir",
    type=click.Path(path_type=Path, exists=True, file_okay=False),
    help="Folder with the server programs of the backup's version.",
)
@click.option(
    "--work-dir",
    type=click.Path(path_type=Path, file_okay=False),
    help="Where the pieces of an incremental backup are unpacked (default: next to DATA_DIR).",
)
@identity_option
@from_option
@force_option
@pass_ctx
def restore_cluster_command(
    ctx: Ctx,
    run_id: str | None,
    data_dir: Path,
    mapping: tuple[str, ...],
    to_time: str | None,
    to_lsn: str | None,
    to_name: str | None,
    to_position: str | None,
    to_latest: bool,
    timeline: int | None,
    pause: bool,
    wal_dir: Path | None,
    binlog_dir: Path | None,
    bin_dir: Path | None,
    work_dir: Path | None,
    folder: Path | None,
    force: bool,
) -> None:
    """Unpack a physical backup into an empty folder, ready to start.

    With one of the --to options, it goes on from there to the moment you choose, using the WAL or
    the binary log that `schedule` has received. Without RUN_ID, the newest backup from before that
    moment is taken. PostgreSQL does this when it starts; for MySQL and MariaDB, it is done here.
    """
    known = _choose_run(ctx, run_id, folder, "physical") if run_id or folder else None
    if (known.data.get("engine") if known else ctx.cfg.source.engine) in ("mysql", "mariadb"):
        if mapping or to_lsn or to_name or timeline or pause or wal_dir or work_dir:
            raise click.UsageError(
                "--tablespace, --to-lsn, --to-name, --timeline, --pause, --wal-dir and --work-dir "
                "are for PostgreSQL"
            )
        until = (
            _server_goal(to_time, to_position, to_latest)
            if to_time or to_position or to_latest
            else None
        )
        _restore_copy(ctx, known, data_dir, until, binlog_dir, bin_dir, folder, force)
        return
    if to_position or binlog_dir:
        raise click.UsageError("--to-position and --binlog-dir are for MySQL and MariaDB")
    goal = _goal(to_time, to_lsn, to_name, to_latest, timeline)
    if pause and (goal is None or to_latest):
        raise click.UsageError("--pause needs --to-time, --to-lsn or --to-name")
    if goal and not run_id and not folder:
        chosen = choose_run(_runs(ctx.cfg), goal)
        if chosen is None:
            _fail(f"no good physical backup was finished before {goal}")
    else:
        chosen = _choose_run(ctx, run_id, folder, "physical")
    tablespaces = {}
    for item in mapping:
        oid, _, where = item.partition("=")
        if not oid.isdigit() or not where:
            raise click.UsageError(f"--tablespace {item}: write OID=FOLDER")
        tablespaces[oid] = Path(where)
    try:
        plan = None
        if goal or chosen.parent_id:
            bin_dir = bin_dir or (None if folder else _bin_dir(ctx.cfg))
        if goal:
            covered = None if folder else covered_until(ctx.cfg)
            click.echo(f"looking for {goal} in the WAL after backup {chosen.run_id}")
            plan = plan_recovery(
                chosen, data_dir, goal, wal_dir=wal_dir, bin_dir=bin_dir, covered_until=covered
            )
            if pause:
                plan.settings["recovery_target_action"] = "pause"
            for line in plan.lines:
                click.echo(f"✓ {line}")
        lines = restore_cluster(
            chosen,
            data_dir,
            tablespaces,
            force=force,
            plan=plan,
            bin_dir=bin_dir,
            work_dir=work_dir,
        )
    except RestoreError as exc:
        _fail(str(exc))
    for line in lines:
        click.echo(f"✓ {line}")
    major = chosen.data.get("server_major", "?")
    click.echo(
        f"\nBefore you start PostgreSQL {major} on {data_dir}:\n"
        "  1. If the original server may still be running, turn off archive_mode and check\n"
        "     archive_command and subscriptions, so the two don't disturb each other.\n"
        "  2. On Debian and Ubuntu, bring postgresql.conf and pg_hba.conf from /etc/postgresql;\n"
        "     they are not part of the data directory.\n"
        f"  3. Start it with: pg_ctl -D {data_dir} start"
        + (_AFTERWARDS if plan else "")
        + (_READABLE.format(data_dir / READABLE_WAL) if plan and plan.sealed else "")
        + (_PAUSED if pause else "")
    )


def _restore_copy(
    ctx: Ctx,
    chosen: Run | None,
    data_dir: Path,
    goal: ServerGoal | None,
    binlog_dir: Path | None,
    bin_dir: Path | None,
    folder: Path | None,
    force: bool,
) -> None:
    """restore-cluster for MySQL and MariaDB."""
    if chosen is None:
        if goal:
            chosen = mysql_recovery.choose_run(_runs(ctx.cfg), goal, "physical")
            if chosen is None:
                _fail(f"no good physical backup that knows its position was made before {goal}")
        else:
            chosen = _choose_run(ctx, None, None, "physical")
    if chosen.type != "physical":
        _fail(f"{chosen.run_id} is a logical backup; use restore or restore-server")
    bin_dir = bin_dir or (None if folder else _bin_dir(ctx.cfg))
    known = re.match(r"[\d.]+", str(chosen.data.get("server_version")))
    version = known[0] if known else "of the original version"
    try:
        refuse_bad(chosen, force)
        settings = layout(chosen)
        plan = None
        if goal:
            archive = mysql_recovery.find_archive(chosen, binlog_dir)
            covered = None if folder else binlog_covered_until(ctx.cfg)
            click.echo(f"looking for {goal} in the binary log after backup {chosen.run_id}")
            plan = mysql_recovery.make_plan(chosen, archive, goal, covered_until=covered)
            for line in plan.lines:
                click.echo(f"✓ {line}")
            version = program_for(chosen, bin_dir).text  # it opens the files, and may be newer
        lines = restore_folder(
            chosen,
            data_dir,
            plan=plan,
            bin_dir=bin_dir,
            step=lambda text: click.echo(f"✓ {text}"),
        )
    except (RestoreError, ToolError, ArchiveError, BinlogError, OSError) as exc:
        _fail(str(exc))
    for line in lines:
        click.echo(f"✓ {line}")
    title = engine_for(chosen.data["engine"]).title
    alone = "skip_slave_start" if title == "MariaDB" else "skip_replica_start"
    layout_lines = "".join(f"       {name} = {value}\n" for name, value in settings.items())
    click.echo(
        f"\nBefore you start {title} on {data_dir}:\n"
        f"  1. Use {title} {version}, or a newer one of the same series. Its user, mostly mysql,\n"
        f"     has to own the folder: chown -R mysql: {data_dir}\n"
        f"  2. These have to be in its configuration, unless they are the defaults:\n"
        f"{layout_lines}"
        "  3. If the original server may still be running, or was a replica itself, start with\n"
        f"     {alone} and event_scheduler = OFF, so the two don't disturb each other.\n"
        "  4. Accounts and passwords are those of the original server"
        + (", as of the backup" if plan else "")
        + ".\n"
        + (_EMPTY.format(", ".join(empty)) if (empty := chosen.data.get("empty_tables")) else "")
    )


_EMPTY = "  5. Tables that are not InnoDB have come back empty: {}\n"

_AFTERWARDS = """
     It replays the WAL first. The server log says when it has arrived ("recovery stopping") and
     when it is open for writing ("archive recovery complete"). Keep the WAL folder where it is
     until then."""
_READABLE = """
     The WAL that it replays is in {}, decrypted. Delete that
     folder when the server is open for writing."""
_PAUSED = """
  4. It stays read-only at that moment. To open it: select pg_wal_replay_resume();"""


def _bin_dir(cfg: Config) -> Path | None:
    return cfg.physical.restore_test.bin_dir if cfg.physical else None


def _goal(
    to_time: str | None,
    to_lsn: str | None,
    to_name: str | None,
    to_latest: bool,
    timeline: int | None,
) -> Goal | None:
    if sum(map(bool, (to_time, to_lsn, to_name, to_latest))) > 1:
        raise click.UsageError("choose one of --to-time, --to-lsn, --to-name and --to-latest")
    if not (to_time or to_lsn or to_name or to_latest):
        if timeline:
            raise click.UsageError("--timeline needs one of the --to options")
        return None
    try:
        return Goal(
            time=parse_moment(to_time) if to_time else None,
            lsn=parse_lsn(to_lsn) if to_lsn else None,
            name=to_name,
            timeline=timeline,
        )
    except ValueError as exc:
        raise click.UsageError(str(exc)) from exc


@main.command("restore-server")
@click.argument("run_id", required=False)
@click.option(
    "--to", "server", required=True, help="An empty server: 'host=... port=... user=...'."
)
@click.option("--to-time", metavar="TIME", help="Recover to '2026-12-25 14:05:00+01:00'.")
@click.option("--to-position", metavar="FILE:POS", help="Recover to a position in the binary log.")
@click.option("--to-latest", is_flag=True, help="Recover everything that has been received.")
@click.option("-d", "--database", "databases", multiple=True, help="Only this one; repeatable.")
@click.option("--password-env", help="Variable that holds the server's password.")
@click.option(
    "--binlog-dir",
    type=click.Path(path_type=Path, exists=True, file_okay=False),
    help="Folder with the binary log (default: the folder `binlog` next to the backup).",
)
@identity_option
@from_option
@force_option
@pass_ctx
def restore_server_command(
    ctx: Ctx,
    run_id: str | None,
    server: str,
    to_time: str | None,
    to_position: str | None,
    to_latest: bool,
    databases: tuple[str, ...],
    password_env: str | None,
    binlog_dir: Path | None,
    folder: Path | None,
    force: bool,
) -> None:
    """MySQL and MariaDB: recover all databases to an exact moment, on an EMPTY server.

    Loads a backup and replays the binary log that `receive-binlog` or `schedule` has received.
    Databases keep their names, so the server must not have any yet, and is never the original one.
    Without RUN_ID, the newest backup from before that moment is taken.
    """
    goal = _server_goal(to_time, to_position, to_latest)
    if run_id or folder:
        chosen = _choose_run(ctx, run_id, folder, "logical")
    else:
        chosen = mysql_recovery.choose_run(_runs(ctx.cfg), goal)
        if chosen is None:
            _fail(f"no good backup that knows its position was made before {goal}")
    try:
        refuse_bad(chosen, force)
        engine = engine_for(chosen.data.get("engine"))
        if engine.name not in ("mysql", "mariadb"):
            _fail(f"{chosen.run_id} is a {engine.title} backup; use restore or restore-cluster")
        if chosen.type != "logical":
            _fail(f"{chosen.run_id} is a physical backup; use restore-cluster")
        endpoint = engine.target(server, password_env)
        archive = mysql_recovery.find_archive(chosen, binlog_dir)
        covered = None if folder else binlog_covered_until(ctx.cfg)
        click.echo(f"looking for {goal} in the binary log after backup {chosen.run_id}")
        plan = mysql_recovery.make_plan(chosen, archive, goal, list(databases), covered)
        for line in plan.lines:
            click.echo(f"✓ {line}")
        lines = mysql_recovery.restore_server(
            plan, endpoint, step=lambda text: click.echo(f"✓ {text}")
        )
    except (RestoreError, ToolError, BinlogError, OSError) as exc:
        _fail(str(exc))
    for line in lines:
        click.echo(f"✓ {line}")
    click.echo(
        "\nBefore you use this server:\n"
        "  1. Accounts and rights are not recovered. globals.sql of the backup has them.\n"
        "  2. Nothing of this is in the server's own binary log: attach no replicas yet, and make\n"
        "     a new backup first."
    )


def _server_goal(to_time: str | None, to_position: str | None, to_latest: bool) -> ServerGoal:
    if sum(map(bool, (to_time, to_position, to_latest))) != 1:
        raise click.UsageError("choose one of --to-time, --to-position and --to-latest")
    try:
        if to_time:
            return ServerGoal(time=parse_moment(to_time))
        if to_position:
            file, _, offset = to_position.rpartition(":")
            if not offset.isdigit():
                raise ValueError(f"not a position: {to_position!r}; write binlog.000012:4711")
            return ServerGoal(position=Position.of(file, int(offset)))
    except (ValueError, BinlogError) as exc:
        raise click.UsageError(str(exc)) from exc
    return ServerGoal()


# --------------------------------------------------------------------------- off-site


@main.command()
@click.argument("run_id", required=False)
@pass_ctx
def push(ctx: Ctx, run_id: str | None) -> None:
    """Copy backups that are not off-site yet to the S3 storage."""
    cfg = ctx.cfg
    if not cfg.remote:
        _fail("remote is not configured", EXIT_CONFIG)
    try:
        event = _with_lock(cfg, "offsite", lambda: do_push(cfg, run_id)[0])
    except LockBusy as exc:
        _busy(exc)
    _finish(cfg, event)


@main.command()
@click.argument("run_id", required=False)
@click.option(
    "-o",
    "--output",
    required=True,
    type=click.Path(path_type=Path, file_okay=False),
    help="Folder to put the run in.",
)
@identity_option
@click.option("--wal", is_flag=True, help="Also the WAL after it, for restore-cluster --to-...")
@click.option("--binlog", is_flag=True, help="Also the binary log, to recover to a moment.")
@kind_option
@pass_ctx
def fetch(
    ctx: Ctx,
    run_id: str | None,
    output: Path,
    wal: bool,
    binlog: bool,
    kind: str | None,
) -> None:
    """Download an off-site backup (default: the newest), decrypt it and verify it."""
    if wal and kind == "logical":
        raise click.UsageError("WAL goes with physical backups")
    kind = "physical" if wal else kind
    cfg = ctx.cfg
    try:
        store = RemoteStore(cfg)
        # A new server may have another address, so look at every server's backups.
        runs = store.list(all_sources=bool(run_id)).runs
        found = find_run(runs, run_id, None if run_id else _kind(cfg, kind))
        if found is None:
            others = "" if run_id else "; with a RUN_ID, copies of other servers are found too"
            _fail(f"no such backup in {store.describe()}{others}")
        if wal and found.type != "physical":
            _fail(f"{run_id} is a logical backup; WAL goes with physical ones")
        fetched = store.fetch(found.run_id, output)
        if wal:
            count, folder = fetch_wal(cfg, fetched)
        if binlog:
            count, folder = fetch_binlog(cfg, fetched)
    except (RemoteError, CryptoError, WalError, BinlogError, OSError) as exc:
        _fail(str(exc))
    click.echo(f"fetched and verified {fetched.run_id} in {fetched.path}")
    if fetched.parent_id:
        names = ", ".join(r.run_id for r in read_chain(fetched)[:-1])
        click.echo(f"it holds only changes, so what it builds on is there as well: {names}")
    if wal:
        click.echo(f"fetched and verified {count} WAL file(s) in {folder}")
    if binlog:
        click.echo(f"fetched and verified {count} piece(s) of binary log in {folder}")


@main.command()
@click.option(
    "-o",
    "--output",
    required=True,
    type=click.Path(path_type=Path, dir_okay=False),
    help="New file for the secret key.",
)
def keygen(output: Path) -> None:
    """Make a key pair for encrypted backups and off-site copies.

    Prints the public key, which goes into `recipients`. Keep a copy of the file somewhere other
    than the backup server and the bucket: without it, nobody can read the backups.
    """
    try:
        click.echo(generate_key(output))
    except (CryptoError, OSError) as exc:
        _fail(str(exc))


@main.command()
@click.argument("run_id", required=False)
@click.option("--dry-run", is_flag=True, help="Show what would be encrypted.")
@pass_ctx
def encrypt(ctx: Ctx, run_id: str | None, dry_run: bool) -> None:
    """Encrypt local backups that were made before backup.encryption was set.

    Without RUN_ID all of them, and the WAL or binary log that was received. The readable files are
    deleted, each one after its encrypted copy is safely on disk.
    """
    cfg = ctx.cfg
    if not cfg.backup.encryption:
        _fail("backup.encryption is not configured", EXIT_CONFIG)
    with _storage(cfg):
        if run_id and find_run(_runs(cfg), run_id) is None:
            _fail(f"no backup {run_id}")
        try:
            done, problems = do_encrypt(cfg, run_id, dry_run)
        except (CryptoError, ConfigError) as exc:
            _fail(str(exc))
    for line in done:
        click.echo(f"{'would encrypt' if dry_run else 'encrypted'} {line}")
    if not done and not problems:
        click.echo("nothing to encrypt")
    if problems:
        _fail("\n".join(problems))


@main.command()
@click.argument("file", type=click.Path(path_type=Path, exists=True, dir_okay=False))
@click.option(
    "-o",
    "--output",
    required=True,
    type=click.Path(path_type=Path, dir_okay=False, allow_dash=True),
    help="New file for the contents, or - for the standard output.",
)
@identity_option
@pass_ctx
def decrypt(ctx: Ctx, file: Path, output: Path) -> None:
    """Decrypt one file of a backup, like `age --decrypt` does."""
    if not is_sealed(file):
        raise click.UsageError(f"{file} is not encrypted: its name does not end with .age")
    if not keyring and ctx.config_path.is_file():
        ctx.cfg  # noqa: B018 - it may name the file with the secret key
    to_file = str(output) != "-"
    try:
        with open_file(file) as source:
            first = source.read(1024 * 1024)  # before a file is made, because the key may not fit
            with output.open("xb") if to_file else nullcontext(sys.stdout.buffer) as out:
                try:
                    out.write(first)
                    shutil.copyfileobj(source, out, 1024 * 1024)
                except BaseException:
                    if to_file:
                        output.unlink()
                    raise
    except FileExistsError:
        _fail(f"{output} already exists; it was not changed")
    except (CryptoError, OSError) as exc:
        _fail(str(exc))


# --------------------------------------------------------------------------- prune, delete


@main.command()
@click.option("--dry-run", is_flag=True, help="Show what would be deleted.")
@click.option("--remote", is_flag=True, help="Clean up the off-site copies instead.")
@pass_ctx
def prune(ctx: Ctx, dry_run: bool, remote: bool) -> None:
    """Delete backups outside the retention rules (never the last good one)."""
    cfg = ctx.cfg
    if remote and not cfg.remote:
        _fail("remote is not configured", EXIT_CONFIG)
    with _storage(cfg):
        deleted, paused, errors = (
            do_remote_prune(cfg, dry_run=dry_run) if remote else do_prune(cfg, dry_run)
        )
        segments = 0
        if (cfg.physical or cfg.binlog) and not paused:
            clean = do_remote_wal_prune if remote else do_wal_prune
            segments, wal_errors = clean(cfg, dry_run)
            errors = [*errors, *wal_errors]
    verb = "would delete" if dry_run else "deleted"
    click.echo(f"{verb} {len(deleted)} backup(s)" + (f": {', '.join(deleted)}" if deleted else ""))
    if segments:
        click.echo(f"{verb} {segments} {log_name(cfg)}")
    if paused:
        click.echo(f"pruning paused: {paused}")
    if errors:
        _fail("\n".join(errors))


@main.command()
@click.argument("run_id")
@click.option("--force", is_flag=True, help="Even if it is the newest good one, or needed.")
@click.confirmation_option(prompt="Delete this backup for good?")
@pass_ctx
def delete(ctx: Ctx, run_id: str, force: bool) -> None:
    """Delete one local backup, for example a damaged one. Off-site copies stay."""
    cfg = ctx.cfg
    with _storage(cfg):
        runs = _runs(cfg)
        found = find_run(runs, run_id)
        if found is None:
            _fail(f"no backup {run_id}")
        if find_run(runs, None, found.type) is found and not force:
            _fail(f"{run_id} is the newest good {found.type} backup; --force deletes it anyway")
        building = [r.run_id for r in runs if found in ancestors(r, runs)]
        if building and not force:
            _fail(
                f"{', '.join(building)} cannot be restored without {run_id}; delete these first, "
                "or use --force"
            )
        try:
            delete_run(found)
        except OSError as exc:
            _fail(f"cannot delete {run_id}: {exc}")
    click.echo(f"deleted {run_id}")


# --------------------------------------------------------------------------- status, check, report


@main.command()
@click.option("--json", "as_json", is_flag=True, help="Machine-readable output.")
@pass_ctx
def status(ctx: Ctx, as_json: bool) -> None:
    """Show backups and overall health. Exits 1 when something needs attention."""
    health = check_health(ctx.cfg)
    if as_json:
        click.echo(json.dumps(health.as_dict(), indent=2, default=str))
    else:
        click.echo(render_text(health))
    sys.exit(EXIT_OK if health.ok else EXIT_FAILED)


@main.command()
@pass_ctx
def metrics(ctx: Ctx) -> None:
    """Print Prometheus metrics."""
    click.echo(render_metrics(ctx.cfg, check_health(ctx.cfg)), nl=False)


@main.command()
@pass_ctx
def check(ctx: Ctx) -> None:
    """Alert if backups are stale or failing, even when the backup job itself never ran."""
    cfg = ctx.cfg
    health = check_health(cfg)
    publish(cfg, health)
    if health.ok:
        click.echo("healthy")
        return
    click.echo("\n".join(health.problems))
    details = health.problems + health.summary_lines()
    _finish(cfg, Event("stale", False, "backups need attention", details), show=False)


@main.command()
@click.option(
    "-o",
    "--output",
    type=click.Path(path_type=Path),
    help="HTML file to write (also writes status.json).",
)
@click.option("--send", is_flag=True, help="Email/Slack the summary as well (daily summary).")
@pass_ctx
def report(ctx: Ctx, output: Path | None, send: bool) -> None:
    """Write the HTML report and/or send a summary."""
    cfg = ctx.cfg
    health = check_health(cfg)
    output = output or cfg.schedule.report_path
    if not output and not send:
        raise click.UsageError("give --output, set schedule.report_path, or use --send")
    if output:
        write_report(health, output, cfg.alerts.label)
        click.echo(f"wrote {output}")
    if send:
        title = "daily summary: healthy" if health.ok else "daily summary: problems found"
        event = Event("summary", health.ok, title, health.problems + health.summary_lines())
        if errors := notify(cfg.alerts, event, force=True):
            _fail("; ".join(errors))


# --------------------------------------------------------------------------- doctor


@main.command()
@click.option("--send-test-alert", is_flag=True, help="Send a test message to every alert channel.")
@pass_ctx
def doctor(ctx: Ctx, send_test_alert: bool) -> None:
    """Check the config, connections, tools and disk before the first real run."""
    cfg = ctx.cfg
    results: list[Finding] = [(True, f"config {ctx.config_path} is valid"), *examine(cfg)]
    names = channels(cfg.alerts)
    results.append((bool(names), f"alert channels: {', '.join(names) or 'none configured'}"))
    email = cfg.alerts.email
    if email and email.username and not (email.starttls or email.ssl):
        results.append((False, "the SMTP password would be sent unencrypted; set starttls or ssl"))
    if send_test_alert and names:
        errors = notify(
            cfg.alerts, Event("test", True, "test alert from backup-guard doctor"), force=True
        )
        results.append(
            (not errors, "test alert sent" if not errors else f"test alert failed: {errors}")
        )

    for ok, text in results:
        click.echo(f"{'✓' if ok else '✗'} {text}")
    sys.exit(EXIT_OK if all(ok for ok, _ in results) else EXIT_FAILED)


# --------------------------------------------------------------------------- receiving


@main.command("receive-wal")
@pass_ctx
def receive_wal(ctx: Ctx) -> None:
    """Receive WAL until it is stopped, for recovery to any moment. `schedule` does this itself.

    Run this as a service when `run` is started by cron. `check` reports when it falls behind.
    """
    cfg = ctx.cfg
    _need_log(cfg, wal=True, binlog=False)
    _receive(cfg)


@main.command("receive-binlog")
@pass_ctx
def receive_binlog(ctx: Ctx) -> None:
    """The same for the binary log of MySQL and MariaDB."""
    cfg = ctx.cfg
    _need_log(cfg, wal=False, binlog=True)
    _receive(cfg)


def _receive(cfg: Config) -> None:
    stop = threading.Event()
    for number in (signal.SIGTERM, signal.SIGINT):
        signal.signal(number, lambda *_: stop.set())
    receiver_for(cfg).run(stop)


# --------------------------------------------------------------------------- schedule


def next_start(cfg: Config, last: datetime | None, now: datetime) -> datetime:
    """When the next cycle is due. A time that was missed while backup-guard was down is due now."""
    if not cfg.schedule.at:
        return last + parse_duration(cfg.schedule.backup_every) if last else now
    zone = ZoneInfo(cfg.schedule.timezone)
    hour, minute = map(int, cfg.schedule.at.split(":"))

    def on_day(day: datetime) -> datetime:
        # Through a timestamp, so a time that daylight saving skips moves to one that exists.
        wall = day.replace(hour=hour, minute=minute, second=0, microsecond=0, fold=0)
        return datetime.fromtimestamp(wall.timestamp(), tz=now.tzinfo)

    base = (last or now).astimezone(zone)
    today = on_day(base)
    return today if today > (last or now) else on_day(base + timedelta(days=1))


@main.command()
@click.option("--now", "run_now", is_flag=True, help="Run a cycle at start instead of waiting.")
@pass_ctx
def schedule(ctx: Ctx, run_now: bool) -> None:
    """Run forever: a full cycle on schedule, a health check every 15 minutes."""
    cfg = ctx.cfg
    check_every = min(timedelta(minutes=15), parse_duration(cfg.schedule.backup_every))
    stopping = False

    def _stop(signum, _frame):
        nonlocal stopping
        if stopping:  # asked twice: stop the backup that is running, too
            sys.exit(128 + signum)
        stopping = True
        log.info("received signal %s, stopping after the current step", signum)

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    runs = _runs(cfg)
    last = runs[-1].started_at if runs else None
    next_cycle = utcnow() if run_now else next_start(cfg, last, utcnow())
    next_check = utcnow() + check_every
    alerted: set[str] = set()
    if cfg.metrics.listen:
        serve(cfg, cfg.metrics.listen)
    when = f"at {cfg.schedule.at} {cfg.schedule.timezone}" if cfg.schedule.at else None
    log.info(
        "scheduler started: cycle %s, next at %s",
        when or f"every {cfg.schedule.backup_every}",
        next_cycle.isoformat(timespec="seconds"),
    )

    with receiving(cfg):
        while not stopping:
            now = utcnow()
            if now >= next_cycle:
                try:
                    event = _with_lock(cfg, "cycle", lambda: do_cycle(cfg))
                    alerted = set()  # the cycle alert already covers the current problems
                except LockBusy as exc:
                    event = Event(
                        "cycle", False, "backup skipped, another run is active", [str(exc)]
                    )
                notify(cfg.alerts, event)
                next_cycle = next_start(cfg, utcnow(), utcnow())
            elif now >= next_check:
                try:
                    health = check_health(cfg)
                    publish(cfg, health)
                    if new := set(health.problems) - alerted:
                        notify(
                            cfg.alerts, Event("stale", False, "backups need attention", sorted(new))
                        )
                    alerted = (alerted | new) if health.problems else set()
                except Exception as exc:  # keep the scheduler alive; report and carry on
                    notify(cfg.alerts, crashed("stale", exc))
                next_check = utcnow() + check_every
            wait = (min(next_cycle, next_check) - utcnow()).total_seconds()
            time.sleep(1 if stopping else min(5.0, max(0.5, wait)))
    log.info("scheduler stopped")


if __name__ == "__main__":  # pragma: no cover
    main()
