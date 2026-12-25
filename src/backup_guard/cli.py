"""Command line: backup-guard <command>.

Exit codes: 0 all good, 1 something failed, 2 bad config or usage, 3 another run holds the lock.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import signal
import sys
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import click

from . import __version__
from .alerts import Event, channels, notify
from .backup import BackupError, check_free_space, prepare_storage
from .config import Config, ConfigError, load_config
from .crypto import CryptoError, generate_key, is_exposed, load_identities, parse_recipients
from .cycle import (
    crashed,
    do_backup,
    do_cycle,
    do_prune,
    do_push,
    do_remote_prune,
    do_remote_test,
    do_restore_test,
    locked,
    publish,
)
from .durations import human_size, parse_duration
from .lock import LockBusy
from .manifest import Run, find_run, is_good, list_runs, utcnow
from .metrics import render_metrics, serve
from .pgtools import (
    PgToolError,
    server_info,
    source_endpoint,
    target_endpoint,
    tool_major_version,
)
from .physical_test import check_can_run, find_bin_dir
from .remote import RemoteError, RemoteStore
from .report import render_text, write_report
from .restore import RestoreError, restore_cluster, restore_logical
from .restore_test import RestoreTestError, scratch_server
from .retention import delete_run
from .secrets import MaskFilter, mask
from .status import check_health
from .verify import verify_run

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
    """PostgreSQL backups that prove they can be restored."""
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
        names = ", ".join(row["databases"] or []) or ("encrypted" if row["encrypted"] else "")
        click.echo(
            f"{row['run_id']}  {row['type']:<8}  {row['status']:<10}  "
            f"{human_size(row['bytes']):>9}  {names}"
        )
    if not rows:
        click.echo("no backups")


@main.command()
@click.argument("run_id", required=False)
@click.option("--all", "all_runs", is_flag=True, help="Verify every backup, not just the newest.")
@click.option("--remote", is_flag=True, help="Download the off-site copy and check that.")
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
    try:
        if remote:
            store = RemoteStore(cfg)
            targets = choose(store.list().runs)
            for r in targets:
                if is_good(r):
                    found = store.check_contents(r)
                else:
                    known = (r.data.get("verify") or {}).get("problems")
                    found = known or r.data.get("errors") or [f"status is {r.status}"]
                problems += [f"{r.run_id}: {p}" for p in found]
        else:
            # A run in progress saves the same manifests, so they take turns.
            with _storage(cfg):
                targets = choose(_runs(cfg))
                for r in targets:
                    problems += [f"{r.run_id}: {p}" for p in verify_run(r)["problems"]]
    except RemoteError as exc:
        _fail(str(exc))
    ok = not problems
    click.echo(f"verified {len(targets)} backup(s): {'ok' if ok else 'PROBLEMS'}")
    for p in problems:
        click.echo(f"  ! {p}")
    if not ok:
        notify(cfg.alerts, Event("verify", False, "backup verification failed", problems))
    sys.exit(EXIT_OK if ok else EXIT_FAILED)


# --------------------------------------------------------------------------- restore test


@main.command("restore-test")
@click.argument("run_id", required=False)
@kind_option
@click.option("--remote", is_flag=True, help="Fetch the off-site copy and test that.")
@pass_ctx
def restore_test(ctx: Ctx, run_id: str | None, kind: str | None, remote: bool) -> None:
    """Restore a backup (default: newest good one) in a scratch place and check it."""
    cfg = ctx.cfg
    if run_id and not kind:
        kind = next((r.type for r in _runs(cfg) if r.run_id == run_id), None)
    kind = _kind(cfg, kind)
    if kind == "logical" and not cfg.restore_test:
        _fail("restore_test is not configured", EXIT_CONFIG)

    def work() -> Event:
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
        return Run.load(folder.resolve())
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
@click.option("--to", "server", required=True, help="libpq connection string of the server.")
@click.option("--as", "new_name", help="Name of the new database (default: the original name).")
@click.option("--password-env", help="Variable that holds the server's password.")
@click.option("-j", "--jobs", type=click.IntRange(1, 64), default=1, show_default=True)
@click.option("--no-owner", is_flag=True, help="Give everything to the connecting user.")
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
        endpoint = target_endpoint(server, password_env)
        click.echo(f"restoring {database} from {chosen.run_id} to {endpoint.describe()} as {name}")
        lines = restore_logical(
            chosen, database, endpoint, name, jobs=jobs, keep_owners=not no_owner, force=force
        )
    except (RestoreError, PgToolError) as exc:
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
@from_option
@force_option
@pass_ctx
def restore_cluster_command(
    ctx: Ctx,
    run_id: str | None,
    data_dir: Path,
    mapping: tuple[str, ...],
    folder: Path | None,
    force: bool,
) -> None:
    """Unpack a physical backup into an empty folder, ready to start."""
    chosen = _choose_run(ctx, run_id, folder, "physical")
    tablespaces = {}
    for item in mapping:
        oid, _, where = item.partition("=")
        if not oid.isdigit() or not where:
            raise click.UsageError(f"--tablespace {item}: write OID=FOLDER")
        tablespaces[oid] = Path(where)
    try:
        lines = restore_cluster(chosen, data_dir, tablespaces, force=force)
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
    )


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
@click.option(
    "--identity",
    type=click.Path(path_type=Path, exists=True, dir_okay=False),
    help="File with the age or SSH secret key.",
)
@kind_option
@pass_ctx
def fetch(
    ctx: Ctx, run_id: str | None, output: Path, identity: Path | None, kind: str | None
) -> None:
    """Download an off-site backup (default: the newest), decrypt it and verify it."""
    cfg = ctx.cfg
    try:
        store = RemoteStore(cfg)
        # A new server may have another address, so look at every server's backups.
        runs = store.list(all_sources=bool(run_id)).runs
        found = find_run(runs, run_id, None if run_id else _kind(cfg, kind))
        if found is None:
            others = "" if run_id else "; with a RUN_ID, copies of other servers are found too"
            _fail(f"no such backup in {store.describe()}{others}")
        fetched = store.fetch(found.run_id, output, identity)
    except (RemoteError, CryptoError, OSError) as exc:
        _fail(str(exc))
    click.echo(f"fetched and verified {fetched.run_id} in {fetched.path}")


@main.command()
@click.option(
    "-o",
    "--output",
    required=True,
    type=click.Path(path_type=Path, dir_okay=False),
    help="New file for the secret key.",
)
def keygen(output: Path) -> None:
    """Make a key pair for encrypted off-site copies.

    Prints the public key for remote.encryption.recipients. Keep the file somewhere other
    than the backup server and the bucket: without it, nobody can read the copies.
    """
    try:
        click.echo(generate_key(output))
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
    verb = "would delete" if dry_run else "deleted"
    click.echo(f"{verb} {len(deleted)} backup(s)" + (f": {', '.join(deleted)}" if deleted else ""))
    if paused:
        click.echo(f"pruning paused: {paused}")
    if errors:
        _fail("\n".join(errors))


@main.command()
@click.argument("run_id")
@click.option("--force", is_flag=True, help="Even if it is the newest good backup.")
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


Finding = tuple[bool, str]


def _check_tools(cfg: Config) -> list[Finding]:
    tools = ["pg_restore"]
    if cfg.logical:
        tools += ["pg_dump", "pg_dumpall"]
    if cfg.physical:
        tools += ["pg_basebackup"]
    found: list[Finding] = []
    for tool in tools:
        if shutil.which(tool):
            found.append((True, f"{tool} {tool_major_version(tool)} found"))
        else:
            found.append((False, f"{tool} not found on PATH"))
    return found


def _check_source(cfg: Config) -> list[Finding]:
    source = source_endpoint(cfg.source)
    try:
        major, version = server_info(source)
    except Exception as exc:
        return [(False, f"cannot connect to source: {mask(str(exc)).strip()}")]
    found: list[Finding] = [(True, f"source {source.describe()} is PostgreSQL {version}")]
    if shutil.which("pg_dump") and tool_major_version("pg_dump") < major:
        found.append((False, f"pg_dump is older than the server ({major}); backups will fail"))
    with source.connect() as conn:
        is_super, replicates, reads_all = conn.execute(
            "select rolsuper, rolreplication, case when current_setting('server_version_num')::int"
            " >= 140000 then pg_has_role(oid, 'pg_read_all_data', 'usage') else true end"
            " from pg_roles where rolname = current_user"
        ).fetchone()
        senders = int(conn.execute("show max_wal_senders").fetchone()[0])
    if cfg.logical and not (is_super or reads_all):
        text = f"{cfg.source.user} is not a member of pg_read_all_data; it may not see every table"
        found.append((False, text))
    if cfg.physical:
        if not (is_super or replicates):
            found.append(
                (False, f"physical backups need: ALTER ROLE {cfg.source.user} REPLICATION")
            )
        elif senders < 2:
            found.append((False, "physical backups need max_wal_senders of 2 or more"))
        else:
            found.append((True, "the backup user may copy the whole cluster"))
        if cfg.physical.restore_test.enabled:
            try:
                check_can_run()
                where = find_bin_dir(major, cfg.physical.restore_test.bin_dir)
                found.append((True, f"PostgreSQL {major} server programs for tests: {where}"))
            except (RestoreTestError, PgToolError) as exc:
                found.append((False, f"physical restore test: {exc}"))
    return found


def _check_storage(cfg: Config) -> list[Finding]:
    storage = cfg.backup.storage
    try:
        prepare_storage(cfg)
        free = check_free_space(storage, cfg.backup.min_free_space_gb)
        if not os.access(storage, os.W_OK | os.X_OK):
            return [(False, f"storage {storage} is not writable for this user")]
    except (BackupError, OSError) as exc:
        return [(False, f"storage: {exc}")]
    found: list[Finding] = [(True, f"storage {storage} writable, {free:.1f} GB free")]
    if storage.stat().st_mode & 0o077:
        found.append((False, f"other users can look into {storage}; run: chmod 700 {storage}"))
    return found


def _check_scratch(cfg: Config) -> list[Finding]:
    if not cfg.logical:
        return []
    if not cfg.restore_test or not cfg.restore_test.enabled:
        return [(True, "restore tests are off (consider turning them on)")]
    try:
        target = scratch_server(cfg)
        major, version = server_info(target)
        source_major, _ = server_info(source_endpoint(cfg.source))
    except Exception as exc:
        return [(False, mask(str(exc)).strip())]
    found: list[Finding] = [(True, f"scratch server {target.describe()} is PostgreSQL {version}")]
    if major < source_major:
        text = f"the scratch server ({major}) is older than the source ({source_major})"
        found.append((False, f"{text}; restores may fail"))
    return found


def _check_remote(cfg: Config) -> list[Finding]:
    if not cfg.remote:
        return [(True, "no off-site copy (consider configuring remote)")]
    found: list[Finding] = []
    try:
        store = RemoteStore(cfg)
        count = len(store.list().runs)
        found.append((True, f"off-site storage {store.describe()}: {count} backup(s)"))
    except RemoteError as exc:
        found.append((False, f"off-site storage: {exc}"))
    enc = cfg.remote.encryption
    if not enc:
        found.append((True, "off-site copies are NOT encrypted (consider remote.encryption)"))
        return found
    try:
        keys = parse_recipients(enc.all_recipients())
        found.append((True, f"off-site copies are encrypted for {len(keys)} key(s)"))
        if enc.identity_file:
            load_identities(enc.identity_file)
            if is_exposed(enc.identity_file):
                found.append((False, f"other users can read the secret key {enc.identity_file}"))
    except (CryptoError, ConfigError) as exc:
        found.append((False, f"encryption: {exc}"))
    if cfg.remote.restore_test_every and not enc.identity_file:
        found.append((False, "remote.restore_test_every needs remote.encryption.identity_file"))
    return found


@main.command()
@click.option("--send-test-alert", is_flag=True, help="Send a test message to every alert channel.")
@pass_ctx
def doctor(ctx: Ctx, send_test_alert: bool) -> None:
    """Check the config, connections, tools and disk before the first real run."""
    cfg = ctx.cfg
    results: list[Finding] = [(True, f"config {ctx.config_path} is valid")]
    for look in (_check_tools, _check_source, _check_storage, _check_scratch, _check_remote):
        try:
            results += look(cfg)
        except Exception as exc:
            results.append((False, mask(f"{look.__name__.strip('_')}: {exc}").strip()))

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

    while not stopping:
        now = utcnow()
        if now >= next_cycle:
            try:
                event = _with_lock(cfg, "cycle", lambda: do_cycle(cfg))
                alerted = set()  # the cycle alert already covers the current problems
            except LockBusy as exc:
                event = Event("cycle", False, "backup skipped, another run is active", [str(exc)])
            notify(cfg.alerts, event)
            next_cycle = next_start(cfg, utcnow(), utcnow())
        elif now >= next_check:
            try:
                health = check_health(cfg)
                publish(cfg, health)
                if new := set(health.problems) - alerted:
                    notify(cfg.alerts, Event("stale", False, "backups need attention", sorted(new)))
                alerted = (alerted | new) if health.problems else set()
            except Exception as exc:  # keep the scheduler alive; report and carry on
                notify(cfg.alerts, crashed("stale", exc))
            next_check = utcnow() + check_every
        wait = (min(next_cycle, next_check) - utcnow()).total_seconds()
        time.sleep(1 if stopping else min(5.0, max(0.5, wait)))
    log.info("scheduler stopped")


if __name__ == "__main__":  # pragma: no cover
    main()
