"""Recovery of a MySQL or MariaDB server to an exact moment.

From dumps:

1. Read the binary log after the backup once, from beginning to end, without touching any server.
   That tells whether it reaches the chosen moment, and whether anything in it cannot be replayed.
2. Load the dumps into an empty server.
3. Replay the log, for each database from the position of its own dump on.

The databases keep their names, because statements in the log use them. So the target has to be a
server without databases of its own, and is never the one that the backup comes from.

From a physical backup, step 2 is not needed: the log is replayed on a server that was started on
the unpacked copy, for everything in it from one position on. See mysql_physical_test.py.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from .binlog import (
    BinlogError,
    Mark,
    Position,
    Series,
    all_series,
    archive_folder,
    dump_marks,
    find_series,
    run_mark,
    unplaced,
)
from .binlog_replay import Goal, Replayed, Replayer, Selection, ServerSink, Sink
from .durations import human_duration
from .engine import engine_for
from .manifest import Run, from_iso, is_good, iso
from .mysql import MySQL, explain, mysql_errors
from .mysql_moment import user_databases
from .mysqltools import Endpoint, query
from .tools import ToolError
from .verify import file_problem

log = logging.getLogger(__name__)

MARKER = "backup_guard_recovery"
_LARGEST_PACKET = 1024**3


def consistent_at(run: Run) -> datetime | None:
    """The first moment that every database of this backup can be recovered to."""
    if run.type == "physical":
        return from_iso((run.data.get("binlog") or {}).get("at"))
    times = [f["binlog"].get("at") for f in run.files if f.get("binlog")]
    return max(map(from_iso, times)) if times and all(times) else None


def marks_of(run: Run) -> dict[str, Mark]:
    """The position of each database in this backup."""
    if run.type == "physical":  # the whole server, at one moment
        mark = run_mark(run)
        return dict.fromkeys(run.data.get("databases") or [], mark) if mark else {}
    return dump_marks(run)


def choose_run(runs: list[Run], goal: Goal, kind: str = "logical") -> Run | None:
    """The newest good backup of this kind from before the goal."""
    for run in reversed(runs):
        marks = marks_of(run)
        if run.type != kind or not is_good(run) or not run_mark(run) or unplaced(run):
            continue
        if goal.time and (ready := consistent_at(run)) and ready > goal.time:
            continue
        if goal.position and any(
            goal.position < m.position for m in (run_mark(run), *marks.values())
        ):
            continue
        return run
    return None


# ----------------------------------------------------------------------------- the plan


@dataclass
class Plan:
    run: Run
    series: Series
    start: Position
    goal: Goal
    found: Replayed  # what a first reading has shown
    marks: dict[str, Mark]
    info: dict[str, Any]
    only: bool  # some databases were chosen
    mariadb: bool
    lines: list[str] = field(default_factory=list)

    @property
    def databases(self) -> list[str]:
        return list(self.marks)

    def selection(self) -> Selection:
        everything = bool(self.info.get("all_databases")) and not self.only
        return Selection(
            {name: mark.position for name, mark in self.marks.items()},
            never=self.info.get("left_out") or [],
            others=everything,
            ignore_case=bool(self.info.get("ignore_case")),
        )


def find_archive(run: Run, given: Path | None = None) -> Path:
    """The binary log that belongs to a backup: in the storage folder, or fetched next to it."""
    mark = run_mark(run)
    if mark is None:
        raise BinlogError(
            f"backup {run.run_id} does not know its position in the binary log. That is written "
            "down only when `binlog` is in the config while the backup is made"
        )
    folder = given or archive_folder(run.path.parent, mark.server)
    if given and given.name != mark.server and (given / mark.server).is_dir():
        folder = given / mark.server
    if not folder.is_dir():
        raise BinlogError(f"there is no binary log of this server in {folder}")
    return folder


def make_plan(
    run: Run,
    folder: Path,
    goal: Goal,
    databases: list[str] | None = None,
    covered_until: datetime | None = None,
) -> Plan:
    """Decide how to get from the backup to the goal. Raises BinlogError when there is no way.

    `covered_until` is the time up to which the archive is known to hold everything.
    """
    first = run_mark(run)
    marks = marks_of(run)
    known = ", ".join(sorted(marks)) or "none"
    if unknown := [name for name in databases or [] if name not in marks]:
        raise BinlogError(f"{unknown[0]} is not in backup {run.run_id}; it holds: {known}")
    if not databases and (without := unplaced(run)):
        raise BinlogError(
            f"backup {run.run_id} does not know the position of {without[0]}: the server was too "
            "busy for a read lock. Start from another backup, or choose the other databases"
        )
    chosen = {n: m for n, m in marks.items() if not databases or n in databases}
    if not chosen and run.type != "physical":
        raise BinlogError(f"backup {run.run_id} has no dump that knows its position")
    series = find_series(folder, first)
    if series is None:
        raise BinlogError(
            f"{first.position.file}, where backup {run.run_id} begins, is not in {folder}. The log "
            "can be used only from backups that were made while it was received"
        )
    _check_goal(run, goal, chosen)
    start = min([first.position, *(m.position for m in chosen.values())])
    mariadb = run.data.get("engine") == "mariadb"
    info = dict(run.data["binlog"])
    plan = Plan(run, series, start, goal, Replayed(), chosen, info, bool(databases), mariadb)
    log.info("reading the binary log from %s to %s", start, goal)
    plan.found = Replayer(series, plan.selection(), Sink(), mariadb).run(start, goal)
    _check_reach(plan, folder, covered_until)
    _describe(plan)
    return plan


def _check_goal(run: Run, goal: Goal, marks: dict[str, Mark]) -> None:
    if goal.time and (ready := consistent_at(run)) and goal.time < ready:
        raise BinlogError(
            f"backup {run.run_id} was made at {iso(ready)}, after {goal}; start from an older one"
        )
    if run.type == "physical" and goal.position and goal.position < run_mark(run).position:
        raise BinlogError(
            f"{goal} is before backup {run.run_id} ({run_mark(run).position}); start from an "
            "older one"
        )
    late = [n for n, m in marks.items() if goal.position and goal.position < m.position]
    if late:
        raise BinlogError(
            f"{goal} is before the position of {late[0]} in backup {run.run_id} "
            f"({marks[late[0]].position}); start from an older one"
        )


def _check_reach(plan: Plan, folder: Path, covered_until: datetime | None) -> None:
    found, goal = plan.found, plan.goal
    reached = found.reached or plan.start
    hole = plan.series.hole(plan.start)
    if hole:
        why = f"; {hole} is missing, and the log after a hole cannot be used"
    elif plan.series.name != all_series(folder)[-1].name:
        why = "; receiving was interrupted there and began anew later, so start from a newer backup"
    else:
        why = ""
    if found.found:
        return
    if reached < max([plan.start, *(m.position for m in plan.marks.values())]):
        raise BinlogError(f"the binary log ends at {reached}, before the backup does{why}")
    if goal.position and reached < goal.position:
        raise BinlogError(f"the binary log ends at {reached}, before {goal}{why}")
    if goal.time and (covered_until is None or covered_until < goal.time or why):
        until = (
            f"the last transaction in it ended at {iso(found.last[0])}"
            if found.last
            else "no transaction is in it"
        )
        known = f"; everything up to {iso(covered_until)} has arrived" if covered_until else ""
        raise BinlogError(
            f"the binary log does not reach {goal}: {until}{known}{why}. --to-latest recovers "
            "all there is"
        )
    if why and not goal.time and not goal.position:
        plan.lines.append(f"the log ends at {reached}{why}")


def _describe(plan: Plan) -> None:
    found = plan.found
    plan.lines.insert(
        0,
        f"{found.transactions} transaction(s) for {len(plan.marks)} database(s) follow this "
        f"backup, up to {found.end or plan.start}",
    )
    if found.last:
        plan.lines.append(f"last transaction before it: {found.last[0].isoformat(sep=' ')}")
    if found.created:
        plan.lines.append(f"created since the backup: {', '.join(dict.fromkeys(found.created))}")
    if found.accounts:
        plan.lines.append(
            f"{found.accounts} statement(s) about accounts and rights will NOT be replayed"
        )
    for skipped in found.skipped[:5]:
        plan.lines.append(f"will NOT be replayed: {skipped}")
    if found.left_open:
        plan.lines.append(
            f"{found.left_open} XA transaction(s) were prepared, but not committed by then"
        )


# ----------------------------------------------------------------------------- the target


def check_target(plan: Plan, engine: MySQL, server: Endpoint) -> None:
    """Refuse a server that is in use. Nothing has been changed on it yet."""
    version, text = engine.version(server)
    source = tuple(int(p) for p in str(plan.run.data["server_version"]).split(".")[:2])
    if version < source:
        raise BinlogError(
            f"the target is {text}, older than the original ({plan.run.data['server_version']}); "
            "the log can be replayed on the same version or a newer one"
        )
    with server.connect() as conn:
        if there := [name for name in user_databases(conn) if name != MARKER]:
            raise BinlogError(
                f"{server.describe()} has databases already ({', '.join(there[:5])}). They keep "
                "their names here, so this needs a server without any (nothing was changed)"
            )
        ignore_case = query(conn, "select @@lower_case_table_names")[0][0] != 0
        if ignore_case != bool(plan.info.get("ignore_case")):
            setting = "above 0" if plan.info.get("ignore_case") else "0"
            raise BinlogError(
                f"lower_case_table_names has to be {setting} on the target, as on the original "
                "server; it can be set only when a server is initialized"
            )


@contextmanager
def _made_ready(server: Endpoint) -> Iterator[None]:
    """Room for long rows, and no events at work, while the log is replayed."""
    with server.connect() as conn:
        packet = int(query(conn, "select @@global.max_allowed_packet")[0][0])
        try:
            query(conn, "set global event_scheduler = off")
            query(conn, f"set global max_allowed_packet = {_LARGEST_PACKET}")
        except mysql_errors() as exc:
            if exc.args[0] != 1290:  # event_scheduler = DISABLED cannot be changed, which is fine
                raise ToolError(
                    f"{server.user} may not prepare the target: {explain(exc)}"
                ) from exc
            query(conn, f"set global max_allowed_packet = {_LARGEST_PACKET}")
    try:
        yield
    finally:
        try:
            with server.connect() as conn:
                query(conn, f"set global max_allowed_packet = {packet}")
        except Exception as exc:  # what went wrong before is more important
            log.warning("cannot set max_allowed_packet back to %d: %s", packet, exc)


@dataclass
class Recovered:
    result: Replayed
    views: list[str]  # that could not be created
    events: int = 0


def recover(
    plan: Plan,
    server: Endpoint,
    *,
    before_create: Callable[[str], None] = lambda name: None,
    timeout: float | None = None,
    step: Callable[[str], None] = log.info,
) -> Recovered:
    """Load the backup and replay the log. The target must have passed check_target()."""
    engine = engine_for(plan.run.data.get("engine"))
    entries = {f["database"]: f for f in plan.run.files if f.get("database") in plan.marks}
    for entry in entries.values():
        if problem := file_problem(plan.run, entry):
            raise BinlogError(problem)
    with _made_ready(server):
        waiting: dict[str, list[str]] = {}
        for name, entry in entries.items():
            before_create(name)
            engine.create_database(server, name, entry.get("settings") or {})
        for name, entry in entries.items():
            path = plan.run.path / entry["name"]
            waiting[name] = engine.load_original(server, name, path, timeout)
            step(f"loaded {name}")
        while any(waiting.values()):  # views that read from databases that came later
            left = {
                name: engine.load_views(server, name, plan.run.path / entries[name]["name"], views)
                for name, views in waiting.items()
                if views
            }
            if left == {name: views for name, views in waiting.items() if views}:
                break
            waiting = left
        done = _replay(plan, server, before_create)
    views = [f"{name}.{view}" for name, found in waiting.items() for view in found]
    return Recovered(done.result, [*views, *done.views], done.events)


def replay(plan: Plan, server: Endpoint) -> Recovered:
    """Replay the log on a server that has all databases of the backup already."""
    with _made_ready(server):
        return _replay(plan, server, lambda name: None)


def _replay(plan: Plan, server: Endpoint, before_create: Callable[[str], None]) -> Recovered:
    with server.connect() as conn:
        explicit = bool(plan.info.get("explicit_timestamps"))
        sink = ServerSink(conn, plan.mariadb, before_create, explicit)
        stop = Goal(position=plan.found.end or plan.start)
        try:
            result = Replayer(plan.series, plan.selection(), sink, plan.mariadb).run(
                plan.start, stop
            )
        except mysql_errors() as exc:
            raise BinlogError(f"the server refused a part of the log: {explain(exc)}") from exc
    with server.connect() as conn:
        events = query(
            conn, "select count(*) from information_schema.events where status = 'ENABLED'"
        )[0][0]
    if (result.transactions, result.statements) != (
        plan.found.transactions,
        plan.found.statements,
    ):
        raise BinlogError(
            f"replayed {result.transactions} transaction(s) instead of {plan.found.transactions}: "
            "the archive has changed meanwhile"
        )
    return Recovered(result, sink.left_out, int(events))


def restore_server(
    plan: Plan, server: Endpoint, step: Callable[[str], None] = log.info
) -> list[str]:
    """For the command line. Returns what to tell the user."""
    engine = engine_for(plan.run.data.get("engine"))
    check_target(plan, engine, server)
    began = datetime.now()
    done = recover(plan, server, step=step)
    took = human_duration((datetime.now() - began).total_seconds())
    lines = [
        f"replayed {done.result.transactions} transaction(s) and {done.result.statements} "
        f"statement(s), up to {done.result.end or plan.start}, in {took}"
    ]
    if done.views:
        lines.append(f"views that read from something not here: {', '.join(done.views[:10])}")
    if done.events:
        lines.append(
            f"{done.events} event(s) are enabled, and event_scheduler is off: SET GLOBAL "
            "event_scheduler = ON starts them"
        )
    return lines
