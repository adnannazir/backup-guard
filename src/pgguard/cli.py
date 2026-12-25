"""Command line: pgguard <command>.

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
from datetime import timedelta
from pathlib import Path

import click

from . import __version__
from .alerts import Event, channels, notify
from .backup import BackupError, check_free_space, run_backup
from .config import Config, ConfigError, load_config
from .durations import human_duration, human_size, parse_duration
from .lock import LockBusy, StorageLock
from .manifest import Run, find_run, list_runs, utcnow
from .pgtools import PgToolError, server_info, source_endpoint, target_endpoint, tool_major_version
from .report import render_text, write_report
from .restore_test import RestoreTestError, run_restore_test
from .retention import apply_prune, plan_prune
from .secrets import MaskFilter
from .status import check_health, restore_test_due
from .verify import verify_run

log = logging.getLogger("pgguard")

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
@click.version_option(__version__, prog_name="pgbackup-guard")
@click.option(
    "-c",
    "--config",
    "config_path",
    type=click.Path(path_type=Path),
    default="pgguard.yml",
    envvar="PGGUARD_CONFIG",
    show_default=True,
    help="Config file (or set PGGUARD_CONFIG).",
)
@click.option("-v", "--verbose", is_flag=True, help="Debug logging.")
@click.option("-q", "--quiet", is_flag=True, help="Warnings and errors only.")
@click.pass_context
def main(ctx: click.Context, config_path: Path, verbose: bool, quiet: bool) -> None:
    """PostgreSQL backups that prove they can be restored."""
    _setup_logging(verbose, quiet)
    # Backups hold everything in your databases: files are for the backup user only.
    os.umask(0o077)
    ctx.obj = Ctx(config_path)


def _locked(cfg: Config) -> StorageLock:
    cfg.backup.storage.mkdir(parents=True, exist_ok=True)
    return StorageLock(cfg.backup.storage)


def _alert(cfg: Config, event: Event) -> None:
    notify(cfg.alerts, event)


# --------------------------------------------------------------------------- backup


def do_backup(cfg: Config) -> tuple[Run | None, Event]:
    try:
        run = run_backup(cfg)
    except (BackupError, PgToolError) as exc:
        return None, Event("backup", False, "backup could not start", [str(exc)])
    result = verify_run(run)
    details = [
        f"{f['database'] or 'globals'}: {human_size(f['size'])} "
        f"in {human_duration(f['duration_s'])}"
        for f in run.files
    ]
    details += run.data["errors"] + result["problems"]
    ok = run.ok and result["ok"]
    title = (
        f"backup of {len(run.data['databases'])} database(s), {human_size(run.size_bytes)}"
        if ok
        else "backup failed"
    )
    return run, Event("backup", ok, title, details, run_id=run.run_id)


@main.command()
@pass_ctx
def backup(ctx: Ctx) -> None:
    """Back up all configured databases, then verify the files."""
    cfg = ctx.cfg
    try:
        with _locked(cfg):
            _run, event = do_backup(cfg)
    except LockBusy as exc:
        click.echo(str(exc), err=True)
        sys.exit(EXIT_LOCKED)
    _alert(cfg, event)
    sys.exit(EXIT_OK if event.ok else EXIT_FAILED)


# --------------------------------------------------------------------------- verify


@main.command()
@click.argument("run_id", required=False)
@click.option("--all", "all_runs", is_flag=True, help="Verify every backup, not just the newest.")
@pass_ctx
def verify(ctx: Ctx, run_id: str | None, all_runs: bool) -> None:
    """Check checksums and readability of a backup (default: the newest)."""
    cfg = ctx.cfg
    runs = list_runs(cfg.backup.storage)
    if all_runs:
        targets = runs
    elif run_id:
        targets = [r for r in runs if r.run_id == run_id]
    else:
        targets = runs[-1:]
    if not targets:
        click.echo("no backup found", err=True)
        sys.exit(EXIT_FAILED)
    problems: list[str] = []
    for run in targets:
        result = verify_run(run)
        problems += [f"{run.run_id}: {p}" for p in result["problems"]]
    ok = not problems
    click.echo(f"verified {len(targets)} backup(s): {'ok' if ok else 'PROBLEMS'}")
    for p in problems:
        click.echo(f"  ! {p}")
    if not ok:
        _alert(cfg, Event("verify", False, "backup verification failed", problems))
    sys.exit(EXIT_OK if ok else EXIT_FAILED)


# --------------------------------------------------------------------------- restore test


def do_restore_test(cfg: Config, run_id: str | None = None) -> Event:
    run = find_run(cfg.backup.storage, run_id)
    if run is None:
        return Event("restore_test", False, "restore test skipped", ["no good backup to test"])
    try:
        result = run_restore_test(cfg, run)
    except (RestoreTestError, PgToolError) as exc:
        return Event(
            "restore_test", False, "restore test could not run", [str(exc)], run_id=run.run_id
        )
    details = []
    for db in result["databases"]:
        failed = [c for c in db["checks"] if not c["ok"]]
        if failed:
            details += [f"{db['database']} / {c['name']}: {c['detail']}" for c in failed]
        else:
            details.append(
                f"{db['database']}: restored in {human_duration(db.get('restore_s', 0))}, "
                f"{len(db['checks'])} checks passed"
            )
    title = (
        f"backup {run.run_id} restored and checked in {human_duration(result['duration_s'])}"
        if result["ok"]
        else f"restore test of backup {run.run_id} failed"
    )
    return Event("restore_test", result["ok"], title, details, run_id=run.run_id)


@main.command("restore-test")
@click.argument("run_id", required=False)
@pass_ctx
def restore_test(ctx: Ctx, run_id: str | None) -> None:
    """Restore a backup (default: newest good one) into the scratch server and check it."""
    cfg = ctx.cfg
    if not cfg.restore_test:
        click.echo("restore_test is not configured", err=True)
        sys.exit(EXIT_CONFIG)
    try:
        with _locked(cfg):
            event = do_restore_test(cfg, run_id)
    except LockBusy as exc:
        click.echo(str(exc), err=True)
        sys.exit(EXIT_LOCKED)
    _alert(cfg, event)
    click.echo(event.text())
    sys.exit(EXIT_OK if event.ok else EXIT_FAILED)


# --------------------------------------------------------------------------- prune


def do_prune(cfg: Config, dry_run: bool = False) -> tuple[list[str], str | None]:
    plan = plan_prune(list_runs(cfg.backup.storage, include_partial=True), cfg.retention, utcnow())
    return apply_prune(plan, dry_run=dry_run), plan.paused


@main.command()
@click.option("--dry-run", is_flag=True, help="Show what would be deleted.")
@pass_ctx
def prune(ctx: Ctx, dry_run: bool) -> None:
    """Delete backups outside the retention rules (never the last good one)."""
    cfg = ctx.cfg
    try:
        with _locked(cfg):
            deleted, paused = do_prune(cfg, dry_run)
    except LockBusy as exc:
        click.echo(str(exc), err=True)
        sys.exit(EXIT_LOCKED)
    verb = "would delete" if dry_run else "deleted"
    click.echo(f"{verb} {len(deleted)} backup(s)" + (f": {', '.join(deleted)}" if deleted else ""))
    if paused:
        click.echo(f"pruning paused: {paused}")


# --------------------------------------------------------------------------- full cycle


def do_cycle(cfg: Config) -> Event:
    details: list[str] = []
    ok = True
    _run, b_event = do_backup(cfg)
    ok &= b_event.ok
    details.append(("✓ " if b_event.ok else "✗ ") + b_event.title)
    if not b_event.ok:
        details += [f"   {d}" for d in b_event.details]

    if b_event.ok and restore_test_due(cfg, list_runs(cfg.backup.storage)):
        r_event = do_restore_test(cfg)
        ok &= r_event.ok
        details.append(("✓ " if r_event.ok else "✗ ") + r_event.title)
        details += [f"   {d}" for d in r_event.details]

    deleted, paused = do_prune(cfg)
    if deleted:
        details.append(f"✓ pruned {len(deleted)} old backup(s)")
    if paused:
        details.append(f"! pruning paused: {paused}")

    health = check_health(cfg)
    if cfg.schedule.report_path:
        try:
            write_report(health, cfg.schedule.report_path, cfg.alerts.label)
        except OSError as exc:  # a broken report must not hide a good backup
            log.error("report: %s", exc)
            details.append(f"! report could not be written: {exc}")
    for problem in health.problems:
        if problem not in " ".join(details):
            details.append(f"! {problem}")
    ok &= health.ok
    title = "backup cycle completed" if ok else "backup cycle has problems"
    return Event("cycle", ok, title, details, run_id=b_event.run_id)


@main.command()
@pass_ctx
def run(ctx: Ctx) -> None:
    """Full cycle: backup, verify, restore test when due, prune, report. Use this from cron."""
    cfg = ctx.cfg
    try:
        with _locked(cfg):
            event = do_cycle(cfg)
    except LockBusy as exc:
        click.echo(str(exc), err=True)
        sys.exit(EXIT_LOCKED)
    _alert(cfg, event)
    click.echo(event.text())
    sys.exit(EXIT_OK if event.ok else EXIT_FAILED)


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
def check(ctx: Ctx) -> None:
    """Alert if backups are stale or failing, even when the backup job itself never ran."""
    cfg = ctx.cfg
    health = check_health(cfg)
    if not health.ok:
        _alert(
            cfg,
            Event(
                "stale", False, "backups need attention", health.problems + health.summary_lines()
            ),
        )
        click.echo("\n".join(health.problems))
    else:
        click.echo("healthy")
    sys.exit(EXIT_OK if health.ok else EXIT_FAILED)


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
        notify(
            cfg.alerts,
            Event("summary", health.ok, title, health.problems + health.summary_lines()),
            force=True,
        )


# --------------------------------------------------------------------------- doctor


@main.command()
@click.option("--send-test-alert", is_flag=True, help="Send a test message to every alert channel.")
@pass_ctx
def doctor(ctx: Ctx, send_test_alert: bool) -> None:
    """Check the config, connections, tools and disk before the first real run."""
    cfg = ctx.cfg
    results: list[tuple[bool, str]] = [(True, f"config {ctx.config_path} is valid")]

    for tool in ("pg_dump", "pg_dumpall", "pg_restore"):
        if shutil.which(tool):
            results.append((True, f"{tool} {tool_major_version(tool)} found"))
        else:
            results.append((False, f"{tool} not found on PATH"))

    try:
        major, version = server_info(source_endpoint(cfg.source))
        results.append(
            (True, f"source {source_endpoint(cfg.source).describe()} is PostgreSQL {version}")
        )
        if shutil.which("pg_dump") and tool_major_version("pg_dump") < major:
            results.append(
                (False, f"pg_dump is older than the server ({major}); backups will fail")
            )
    except Exception as exc:
        results.append((False, f"cannot connect to source: {exc}"))

    try:
        cfg.backup.storage.mkdir(parents=True, exist_ok=True)
        free = check_free_space(cfg.backup.storage, cfg.backup.min_free_space_gb)
        results.append((True, f"storage {cfg.backup.storage} writable, {free:.1f} GB free"))
    except Exception as exc:
        results.append((False, f"storage: {exc}"))

    if cfg.restore_test and cfg.restore_test.enabled:
        try:
            target = target_endpoint(cfg.restore_test.target, cfg.restore_test.password_env)
            _major, version = server_info(target)
            results.append((True, f"scratch server {target.describe()} is PostgreSQL {version}"))
        except Exception as exc:
            results.append((False, f"cannot connect to scratch server: {exc}"))
    else:
        results.append((True, "restore tests are off (consider turning them on)"))

    names = channels(cfg.alerts)
    results.append((bool(names), f"alert channels: {', '.join(names) or 'none configured'}"))
    if send_test_alert and names:
        errors = notify(
            cfg.alerts, Event("test", True, "test alert from pgguard doctor"), force=True
        )
        results.append(
            (not errors, "test alert sent" if not errors else f"test alert failed: {errors}")
        )

    for ok, text in results:
        click.echo(f"{'✓' if ok else '✗'} {text}")
    sys.exit(EXIT_OK if all(ok for ok, _ in results) else EXIT_FAILED)


# --------------------------------------------------------------------------- schedule


@main.command()
@click.option("--now", "run_now", is_flag=True, help="Run a cycle at start instead of waiting.")
@pass_ctx
def schedule(ctx: Ctx, run_now: bool) -> None:
    """Run forever: a full cycle every schedule.backup_every, a health check every 15 minutes."""
    cfg = ctx.cfg
    every = parse_duration(cfg.schedule.backup_every)
    check_every = min(timedelta(minutes=15), every)
    stopping = False

    def _stop(signum, _frame):
        nonlocal stopping
        stopping = True
        log.info("received signal %s, stopping after the current step", signum)

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    runs = list_runs(cfg.backup.storage)
    last = runs[-1].started_at if runs else None
    next_cycle = utcnow() if run_now or last is None else last + every
    next_check = utcnow() + check_every
    alerted_problems: set[str] = set()
    log.info(
        "scheduler started: cycle every %s, next at %s",
        cfg.schedule.backup_every,
        next_cycle.isoformat(timespec="seconds"),
    )

    while not stopping:
        now = utcnow()
        if now >= next_cycle:
            try:
                with _locked(cfg):
                    event = do_cycle(cfg)
                _alert(cfg, event)
                alerted_problems = set()  # the cycle alert already covered current problems
            except LockBusy as exc:
                log.warning("%s; skipping this cycle", exc)
            except Exception:  # keep the scheduler alive; report and carry on
                log.exception("cycle crashed")
                _alert(cfg, Event("cycle", False, "backup cycle crashed", ["see pgguard logs"]))
            next_cycle = utcnow() + every
        elif now >= next_check:
            health = check_health(cfg)
            new = set(health.problems) - alerted_problems
            if new:
                _alert(cfg, Event("stale", False, "backups need attention", sorted(new)))
                alerted_problems |= new
            if health.ok:
                alerted_problems = set()
            if cfg.schedule.report_path:
                try:
                    write_report(health, cfg.schedule.report_path, cfg.alerts.label)
                except OSError as exc:
                    log.error("report: %s", exc)
            next_check = utcnow() + check_every
        time.sleep(
            1
            if stopping
            else min(5.0, max(0.5, (min(next_cycle, next_check) - utcnow()).total_seconds()))
        )
    log.info("scheduler stopped")


if __name__ == "__main__":  # pragma: no cover
    main()
