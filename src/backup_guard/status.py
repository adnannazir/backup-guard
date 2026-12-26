"""Health of the backup set: is there a recent good backup, did it restore, is it off-site?"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from . import binlog
from .config import Config
from .durations import human_duration, human_size, parse_duration
from .lock import is_locked
from .manifest import (
    Run,
    from_iso,
    is_good,
    is_intact,
    iso,
    link_chains,
    list_runs,
    load_state,
    utcnow,
)
from .mysql_recovery import consistent_at as mysql_consistent_at
from .recovery import consistent_at
from .retention import CLOCK_TOLERANCE
from .wal import (
    MOMENT_TEST,
    Archive,
    WalError,
    archive_folder,
    backup_end,
    receiver_state,
    settled_chain,
)


@dataclass
class KindHealth:
    """One kind of backup: logical or physical."""

    kind: str
    runs: list[Run] = field(default_factory=list)
    last_good: Run | None = None
    last_run: Run | None = None
    last_restore_test: dict[str, Any] | None = None
    remote: dict[str, Any] | None = None
    last_remote_test: dict[str, Any] | None = None


@dataclass
class WalHealth:
    """What is received between backups for recovery to any moment: WAL, or a binary log."""

    title: str = "WAL"
    kind: str = "physical"  # the backups that it goes on from
    since: datetime | None = None  # recovery is possible from this moment on
    until: datetime | None = None  # up to here everything has arrived, by the server's clock
    seen_at: datetime | None = None  # when that was, by ours
    behind_bytes: int | None = None
    size_bytes: int = 0
    error: str | None = None
    missing: str | None = None  # the first hole after the newest good physical backup
    offsite_at: datetime | None = None
    offsite_error: str | None = None
    last_test: dict[str, Any] | None = None

    @property
    def key(self) -> str:
        return "wal" if self.title == "WAL" else "binlog"

    def as_dict(self) -> dict[str, Any]:
        return {
            "recoverable_from": iso(self.since),
            "recoverable_until": iso(self.until) if self.since and not self.missing else None,
            "received_until": iso(self.until),
            "behind_bytes": self.behind_bytes,
            "archive_bytes": self.size_bytes,
            "missing": self.missing,
            "error": self.error,
            "last_offsite_copy": iso(self.offsite_at),
            "last_recovery_test": self.last_test,
        }


@dataclass
class Health:
    ok: bool
    problems: list[str] = field(default_factory=list)
    runs: list[Run] = field(default_factory=list)
    kinds: dict[str, KindHealth] = field(default_factory=dict)
    checked_at: datetime = field(default_factory=utcnow)
    remote_on: bool = False
    engine: str = "postgresql"
    wal: WalHealth | None = None

    @property
    def main(self) -> KindHealth:
        """Logical backups, or physical ones when those are all there is."""
        return next(iter(self.kinds.values()), KindHealth("logical"))

    @property
    def last_good(self) -> Run | None:
        return self.main.last_good

    @property
    def last_run(self) -> Run | None:
        return self.main.last_run

    @property
    def last_restore_test(self) -> dict[str, Any] | None:
        return self.main.last_restore_test

    @property
    def total_size(self) -> int:
        return sum(r.size_bytes for r in self.runs)

    def _ago(self, when: datetime | None) -> str:
        return f"{human_duration((self.checked_at - when).total_seconds())} ago" if when else "?"

    def _test_line(self, test: dict[str, Any] | None) -> str:
        if not test:
            return "never"
        state = "passed" if test.get("ok") else "FAILED"
        return (
            f"{state}, backup {test.get('run_id')}, took "
            f"{human_duration(test.get('duration_s', 0))}, "
            f"{self._ago(from_iso(test.get('finished_at')))}"
        )

    def summary_lines(self) -> list[str]:
        lines = []
        for kind in self.kinds.values():
            name = "" if kind is self.main else f"{kind.kind} "
            good = kind.last_good
            size = f", {human_size(good.size_bytes)}" if good else ""
            when = f"{good.run_id} ({self._ago(good.started_at)}{size})" if good else "none"
            lines.append(f"Last good {name}backup: {when}")
            lines.append(f"Last {name}restore test: {self._test_line(kind.last_restore_test)}")
            if self.remote_on:
                copy = kind.remote
                where = (
                    f"{copy['run_id']} ({self._ago(from_iso(copy.get('uploaded_at')))}"
                    f"{', encrypted' if copy.get('encrypted') else ''})"
                    if copy
                    else "none"
                )
                lines.append(f"Last off-site {name}copy: {where}")
                if kind.last_remote_test:
                    tested = self._test_line(kind.last_remote_test)
                    lines.append(f"Last off-site {name}restore test: {tested}")
        lines.append(f"Backups kept: {len(self.runs)}, {human_size(self.total_size)} in total")
        if self.wal:
            lines += self._wal_lines(self.wal)
        return lines

    def _wal_lines(self, wal: WalHealth) -> list[str]:
        window = "not possible yet"
        if wal.since and wal.until:
            until = f"until {wal.missing}" if wal.missing else f"until {self._ago(wal.seen_at)}"
            window = f"from {wal.since:%Y-%m-%d %H:%M} UTC {until}"
        lines = [
            f"Recovery to any moment: {window}, {human_size(wal.size_bytes)} of {wal.title}",
            f"Last recovery test: {self._test_line(wal.last_test)}",
        ]
        if self.remote_on:
            when = self._ago(wal.offsite_at) if wal.offsite_at else "never"
            lines.append(f"Last off-site copy of {wal.title}: {when}")
        return lines

    def as_dict(self) -> dict[str, Any]:
        def one(kind: KindHealth) -> dict[str, Any]:
            return {
                "last_good_backup": kind.last_good.run_id if kind.last_good else None,
                "last_run": kind.last_run.run_id if kind.last_run else None,
                "last_run_status": kind.last_run.status if kind.last_run else None,
                "last_restore_test": kind.last_restore_test,
                "last_offsite_copy": kind.remote,
                "last_offsite_restore_test": kind.last_remote_test,
            }

        main = one(self.main)
        return {
            "ok": self.ok,
            "problems": self.problems,
            "checked_at": self.checked_at.isoformat(timespec="seconds"),
            **{k: main[k] for k in list(main)[:4]},
            "backups": len(self.runs),
            "total_bytes": self.total_size,
            "kinds": {name: one(kind) for name, kind in self.kinds.items()},
            **({self.wal.key: self.wal.as_dict()} if self.wal else {}),
        }


def newest_test(*tests: dict[str, Any] | None) -> dict[str, Any] | None:
    return max((t for t in tests if t), key=lambda t: t.get("finished_at") or "", default=None)


def _due(last: str | None, every: str, now: datetime) -> bool:
    # A little slack so a daily cycle that runs a few minutes early still counts.
    return not last or now - from_iso(last) >= parse_duration(every) * 0.99 - timedelta(minutes=1)


def _test_due(last: dict[str, Any] | None, every: str, now: datetime | None) -> bool:
    if last and not last.get("ok"):
        return True  # find out soon whether the newer backup is better
    return _due((last or {}).get("finished_at"), every, now or utcnow())


def restore_test_due(cfg: Config, kind: KindHealth, now: datetime | None = None) -> bool:
    options = test_options(cfg, kind.kind)
    if not options or not options.enabled:
        return False
    return _test_due(kind.last_restore_test, options.every, now)


def remote_test_due(cfg: Config, kind: KindHealth, now: datetime | None = None) -> bool:
    if not cfg.remote or not cfg.remote.restore_test_every or not test_options(cfg, kind.kind):
        return False
    return _test_due(kind.last_remote_test, cfg.remote.restore_test_every, now)


def recovery_test_due(cfg: Config, health: Health, now: datetime | None = None) -> bool:
    if not cfg.recovery_test_every:
        return False
    return _test_due(health.wal.last_test, cfg.recovery_test_every, now)


def physical_due(
    cfg: Config, kind: KindHealth, now: datetime | None = None, wal: WalHealth | None = None
) -> bool:
    if not cfg.physical:
        return False
    if wal and wal.missing:  # only a new backup makes recovery to the present possible again
        return True
    if wal and wal.last_test and not wal.last_test.get("ok") and kind.last_good:
        if wal.last_test.get("run_id") == kind.last_good.run_id:
            return True
    last = kind.last_good.data.get("started_at") if kind.last_good else None
    return _due(last, cfg.physical.every, now or utcnow())


def test_options(cfg: Config, kind: str):
    if kind == "physical":
        return cfg.physical.restore_test if cfg.physical else None
    return cfg.restore_test


def stale_limit(cfg: Config, kind: str) -> timedelta:
    if kind == "physical":
        return parse_duration(cfg.physical.every) * 1.5 + timedelta(hours=2)
    return timedelta(hours=cfg.alerts.stale_after_hours)


def _kind_health(cfg: Config, kind: str, runs: list[Run]) -> KindHealth:
    storage, key = cfg.backup.storage, cfg.source.key
    mine = [r for r in runs if r.type == kind and r.status != "unreadable"]
    good = [r for r in mine if is_good(r)]
    return KindHealth(
        kind=kind,
        runs=mine,
        last_run=mine[-1] if mine else None,
        last_good=good[-1] if good else None,
        last_restore_test=newest_test(
            *(r.restore_test for r in mine), load_state(storage, key, f"restore-test.{kind}")
        ),
        remote=load_state(storage, key, f"remote.{kind}") if cfg.remote else None,
        last_remote_test=load_state(storage, key, f"restore-test.offsite-{kind}")
        if cfg.remote
        else None,
    )


def _kind_problems(cfg: Config, health: KindHealth, now: datetime) -> list[str]:
    kind = health.kind
    name = "" if kind == "logical" else f"{kind} "
    problems = []
    limit = stale_limit(cfg, kind)
    limit_text = human_duration(limit.total_seconds())

    def age(when: datetime) -> str:
        return human_duration((now - when).total_seconds())

    good = health.last_good
    if not good:
        problems.append(f"no good {name}backup exists")
    elif now - good.started_at > limit:
        problems.append(
            f"newest good {name}backup is {age(good.started_at)} old (limit {limit_text})"
        )

    if health.last_run and not is_good(health.last_run):
        run = health.last_run
        verify = run.data.get("verify") or {}
        reasons = run.data.get("errors") or verify.get("problems") or [run.broken or run.status]
        problems.append(
            f"newest {name}run {run.run_id} is not good: {'; '.join(dict.fromkeys(reasons[:2]))}"
        )
    there = {r.run_id for r in health.runs}
    for run in health.runs:
        if run is health.last_run or not run.ok or is_good(run):
            continue
        if not is_intact(run):
            why = (run.data["verify"].get("problems") or ["failed verification"])[0]
            problems.append(f"{name}run {run.run_id} failed verification: {why}")
        elif run.parent_id not in there:  # otherwise, the one it builds on has its own line
            problems.append(f"{name}run {run.run_id} cannot be restored: {run.broken}")

    options = test_options(cfg, kind)
    if options and options.enabled:
        test_limit = parse_duration(options.every) * 1.5 + timedelta(hours=1)
        test = health.last_restore_test
        if test is None:
            if good and now - health.runs[0].started_at > test_limit:
                problems.append(f"no {name}restore test has ever run")
        else:
            if not test.get("ok"):
                problems.append(f"last {name}restore test (backup {test.get('run_id')}) failed")
            finished = from_iso(test.get("finished_at"))
            if finished and now - finished > test_limit:
                problems.append(f"last {name}restore test was {age(finished)} ago")

    if cfg.remote:
        copy = health.remote
        started = from_iso(copy.get("backup_started_at")) if copy else None
        if good and started is None:
            if now - health.runs[0].started_at > timedelta(hours=2):
                problems.append(f"no {name}backup has been copied off-site")
        elif started and now - started > limit:
            problems.append(f"newest off-site {name}copy is {age(started)} old")
        test = health.last_remote_test
        if test and not test.get("ok"):
            problems.append(f"last off-site {name}restore test ({test.get('run_id')}) failed")
        if test and cfg.remote.restore_test_every:
            finished = from_iso(test.get("finished_at"))
            allowed = parse_duration(cfg.remote.restore_test_every) * 1.5 + timedelta(hours=1)
            if finished and now - finished > allowed:
                problems.append(f"last off-site {name}restore test was {age(finished)} ago")
    return problems


def _wal_health(cfg: Config, physical: KindHealth, cluster: str | None) -> WalHealth:
    storage, key = cfg.backup.storage, cfg.source.key
    state = receiver_state(storage, key) or {}
    health = WalHealth(
        until=from_iso(state.get("covered_until")),
        seen_at=from_iso(state.get("covered_seen_at")),
        behind_bytes=state.get("behind_bytes"),
        error=state.get("error"),
        offsite_at=from_iso(state.get("offsite_at")),
        offsite_error=state.get("offsite_error"),
        last_test=load_state(storage, key, MOMENT_TEST),
    )
    if not cluster:
        return health
    folder = archive_folder(storage, cluster)
    health.size_bytes = Archive(folder).bytes_on_disk if folder.is_dir() else 0
    good = [r for r in physical.runs if is_good(r) and backup_end(r)]
    end_of_newest = None
    for run in reversed(good):
        if backup_end(run).system_id != cluster:
            break
        try:
            chain = settled_chain(run, folder)[1]
        except WalError as exc:
            if run is good[-1]:
                health.missing = str(exc)
            break
        if run is good[-1]:
            health.missing = chain.missing
            end_of_newest = chain.last_name
        if not chain or chain.last_name != end_of_newest:
            break  # there is a hole between this backup and the next one
        health.since = consistent_at(run)
    return health


def _binlog_health(cfg: Config, kinds: dict[str, KindHealth]) -> WalHealth:
    """The log goes on from backups of both kinds, so the newest one counts, whatever it is."""
    storage, key = cfg.backup.storage, cfg.source.key
    state = binlog.receiver_state(storage, key) or {}
    health = WalHealth(
        title="binary log",
        kind=next(iter(kinds)),
        until=from_iso(state.get("covered_until")),
        seen_at=from_iso(state.get("covered_seen_at")),
        behind_bytes=state.get("behind_bytes"),
        error=state.get("error"),
        offsite_at=from_iso(state.get("offsite_at")),
        offsite_error=state.get("offsite_error"),
        last_test=load_state(storage, key, binlog.MOMENT_TEST),
    )
    if not state.get("server"):
        return health
    folder = binlog.archive_folder(storage, state["server"])
    health.size_bytes = binlog.bytes_on_disk(folder)
    every = binlog.all_series(folder)
    runs = sorted((r for k in kinds.values() for r in k.runs), key=lambda r: r.started_at)
    good = [r for r in runs if is_good(r)]
    if not every or not good:
        return health
    health.kind = good[-1].type
    newest = every[-1]
    for run in reversed(good):
        mark = binlog.run_mark(run)
        series = binlog.find_series(folder, mark) if mark else None
        if run is good[-1]:
            health.missing = _binlog_hole(state, mark, binlog.unplaced(run), series, newest)
            if health.missing:
                break
        if series is None or series.name != newest.name or series.hole(mark.position):
            break
        if binlog.unplaced(run):
            break
        health.since = mysql_consistent_at(run)
    return health


def _binlog_hole(
    state: dict[str, Any],
    mark: binlog.Mark | None,
    without: list[str],
    series: binlog.Series | None,
    newest: binlog.Series,
) -> str | None:
    """Why the log does not go on from the newest backup, in a few words."""
    if mark is None:
        return "its beginning: the backup does not know its position"
    if without:
        return f"its beginning: {without[0]} was dumped without its position"
    if series is None:
        return str(mark.position)
    if series.name != newest.name:
        return str(binlog.Position(series.last.number, series.last.end, series.last.file))
    if hole := series.hole(mark.position):
        return hole
    if text := state.get("statement_at"):  # nothing after it can be replayed
        file, _, offset = text.rpartition(":")
        at = binlog.Position.of(file, int(offset))
        seen = from_iso(state.get("statement_seen_at"))
        if mark.position <= at and seen.timestamp() >= mark.created:
            return f"{text}, where a statement changed rows (binlog_format was not ROW)"
    return None


def _wal_problems(cfg: Config, health: WalHealth, start: KindHealth, now: datetime) -> list[str]:
    problems = []
    title = health.title
    command = "receive-wal" if cfg.wal else "receive-binlog"
    limit = parse_duration(cfg.log.max_lag)
    limit_text = human_duration(limit.total_seconds())
    why = f": {health.error}" if health.error else ""
    if health.seen_at is None:
        hint = why or f"; run `backup-guard {command}` or `schedule`"
        problems.append(f"no {title} has been received yet{hint}")
    elif now - health.seen_at > limit:
        age = human_duration((now - health.seen_at).total_seconds())
        problems.append(f"{title} was last complete {age} ago (limit {limit_text}){why}")
    name = "physical " if health.kind == "physical" else ""
    if health.missing and start.last_good:
        problems.append(
            f"{title} after {name}backup {start.last_good.run_id} has a hole at "
            f"{health.missing}; recovery ends there until there is a new {name}backup"
        )
    if health.offsite_error and (
        health.offsite_at is None or now - health.offsite_at > max(limit, timedelta(hours=1))
    ):
        problems.append(f"{title} is not copied off-site: {health.offsite_error}")
    test, every = health.last_test, cfg.recovery_test_every
    if every and test:
        if not test.get("ok"):
            problems.append(f"last recovery test (backup {test.get('run_id')}) failed")
        finished = from_iso(test.get("finished_at"))
        if finished and now - finished > parse_duration(every) * 1.5 + timedelta(hours=1):
            age = human_duration((now - finished).total_seconds())
            problems.append(f"last recovery test was {age} ago")
    return problems


def _vanished_databases(cfg: Config, runs: list[Run]) -> list[str]:
    """With `databases: all`, a database that disappears is worth one alert."""
    good = [r for r in runs if is_good(r) and r.type == "logical"]
    if cfg.source.databases != "all" or len(good) < 2:
        return []
    gone = set(good[-2].data.get("databases", [])) - set(good[-1].data.get("databases", []))
    gone -= set(cfg.source.exclude)
    if not gone:
        return []
    return [
        f"in backup {good[-2].run_id} but not in {good[-1].run_id}: database "
        f"{', '.join(sorted(gone))}"
    ]


def mark_missing_files(runs: list[Run]) -> None:
    """Treat runs with missing or short files as damaged, without writing that down."""
    for run in runs:
        if is_intact(run) and (problems := run.quick_problems()):
            run.data["verify"] = {"ok": False, "problems": problems}
    link_chains(runs)


def check_health(cfg: Config, now: datetime | None = None) -> Health:
    now = now or utcnow()
    storage = cfg.backup.storage
    everything = list_runs(storage, include_partial=True, source_key=cfg.source.key)
    runs = [r for r in everything if r.status != "partial"]
    mark_missing_files(runs)
    health = Health(
        ok=True,
        runs=runs,
        checked_at=now,
        remote_on=bool(cfg.remote),
        engine=cfg.source.engine,
    )
    for kind in cfg.kinds:
        health.kinds[kind] = _kind_health(cfg, kind, runs)
        health.problems += _kind_problems(cfg, health.kinds[kind], now)

    if cfg.wal:
        physical = health.kinds["physical"]
        cluster = (receiver_state(storage, cfg.source.key) or {}).get("system_identifier")
        health.wal = _wal_health(cfg, physical, cluster)
        health.problems += _wal_problems(cfg, health.wal, physical, now)
    elif cfg.binlog:
        health.wal = _binlog_health(cfg, health.kinds)
        health.problems += _wal_problems(cfg, health.wal, health.kinds[health.wal.kind], now)

    health.problems += _vanished_databases(cfg, runs)
    for run in runs:
        if run.status == "unreadable":
            health.problems.append(f"run {run.run_id}: {'; '.join(run.data['errors'])}")
        elif run.started_at > now + CLOCK_TOLERANCE:
            health.problems.append(
                f"run {run.run_id} is dated in the future; check the clock, then delete the run"
            )
    newest = runs[-1].run_id if runs else ""
    crashed = [r for r in everything if r.status == "partial" and r.run_id > newest]
    if crashed and not is_locked(storage):
        health.problems.append(f"run {crashed[-1].run_id} was interrupted before it finished")

    health.ok = not health.problems
    return health
