"""Recovery to an exact moment: which WAL is needed, whether the moment is in it, and the settings.

PostgreSQL does the recovery itself, from the settings that are written here. Before that, the WAL
is read once with pg_waldump, for two reasons:

* PostgreSQL finds out only at the end, after hours of replay, that the moment lies beyond the
  WAL. Reading alone is much faster.
* A tablespace that was created after the backup is created again during replay, at its original
  path. On the machine of the original server that path belongs to the running database, and the
  copy would write into its files.
"""

from __future__ import annotations

import logging
import re
import shlex
import shutil
import subprocess
import tempfile
from collections.abc import Iterator
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from pathlib import Path

from .crypto import SUFFIX, is_sealed, open_file, plain_name
from .durations import human_size
from .manifest import Run, from_iso, is_good, iso
from .secrets import child_env
from .wal import (
    INCOMING,
    Archive,
    Chain,
    WalError,
    backup_end,
    chain_after,
    format_lsn,
    parse_lsn,
    read_partial,
    read_wal_range,
    segment_name,
    unpack_segment,
)

log = logging.getLogger(__name__)

# Segments that are unpacked at a time for reading: 128 MB, unless their size was changed.
WINDOW = 8
# The folder in a new data directory with the WAL from an encrypted archive.
READABLE_WAL = "backup-guard-wal"

_LSN = r"lsn: ([0-9A-F]+/[0-9A-F]+)"
_ANY = re.compile(_LSN)
_TABLESPACE = re.compile(_LSN + r", .*?desc: CREATE (\d+) \"(.*)\"$")
_ENDED = re.compile(
    _LSN + r", .*?desc: (?:COMMIT|ABORT)(?:_PREPARED)?\b.*?"
    r"(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(?:\.\d+)?) UTC"
)
_RESTORE_POINT = re.compile(_LSN + r", .*?desc: RESTORE_POINT (.*)$")


@dataclass(frozen=True)
class Goal:
    """Where recovery has to stop. Without time, lsn and name it goes on to the end of the WAL."""

    time: datetime | None = None
    lsn: int | None = None
    name: str | None = None
    timeline: int | None = None

    def __str__(self) -> str:
        if self.time:
            return self.time.isoformat(sep=" ")
        if self.lsn is not None:
            return format_lsn(self.lsn)
        return f"restore point {self.name}" if self.name else "the end of the WAL"


def parse_moment(text: str) -> datetime:
    """A time with its zone. Without one, nobody can tell whose afternoon was meant."""
    try:
        moment = datetime.fromisoformat(re.sub(r"\s*[zZ]$", "+00:00", text.strip()))
    except ValueError:
        raise ValueError(
            f"not a time: {text!r}; write it like '2026-12-25 14:05:00+01:00'"
        ) from None
    if moment.tzinfo is None:
        raise ValueError(f"which time zone? write '{text}Z' for UTC, or '{text}+01:00'")
    return moment


# ----------------------------------------------------------------------------- reading ahead


@dataclass
class Reach:
    """What was found in the WAL up to the goal."""

    found: bool  # the goal lies in this WAL, and recovery will stop there
    # The last transaction before it: when and where. For a position, the last record.
    last: tuple[datetime | None, int] | None = None
    after: bool = True  # a position is followed by at least one more record
    tablespaces: list[tuple[int, str]] = field(default_factory=list)  # created where, and folder
    stop: int | None = None  # the position of the goal, when it is in this WAL


def _waldump(
    program: Path, folder: Path, timeline: int, kind: str | None, start: int, end: int
) -> str:
    """Records of one kind, or all, that begin and end between two positions."""
    done = subprocess.run(
        [
            *(str(program), f"--path={folder}", f"--timeline={timeline}"),
            *(f"--start={format_lsn(start)}", f"--end={format_lsn(end)}"),
            *([f"--rmgr={kind}"] if kind else []),
        ],
        env={**child_env(), "TZ": "UTC", "LC_ALL": "C"},
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        errors="replace",
        check=False,
    )
    # An error is what the end of the WAL looks like: the last page was not written to its end.
    if done.returncode and not re.search(r"invalid|could not find a valid record", done.stderr):
        raise WalError(f"pg_waldump: {done.stderr.strip()[-400:]}")
    if done.stderr:
        log.debug("pg_waldump: %s", done.stderr.strip()[-400:])
    return done.stdout


def _still(path: Path) -> Path:
    """Where a finished segment is now: the receiver may have moved it into the archive."""
    folder = path.parent.parent if path.parent.name == INCOMING else path.parent
    moved = [folder / path.name, folder / f"{path.name}{SUFFIX}"]
    return next((place for place in (path, *moved) if place.exists()), moved[0])


def _received(path: Path) -> bytes:
    """What there is of an unfinished segment, also when it was finished a moment ago."""
    finished = path.with_name(plain_name(path.name).removesuffix(".partial"))
    for place in (path, finished, _still(finished), _still(path)):
        try:
            return read_partial(place)
        except FileNotFoundError:
            continue
    raise WalError(f"{path.name} has disappeared")


def _windows(
    chain: Chain, start: int, stop: int | None, scratch: Path
) -> Iterator[tuple[Path, int, int]]:
    """Unpack the chain bit by bit. Gives (folder, start, end) for pg_waldump.

    A record can begin in one segment and end in the next, so each window begins with the last
    segment of the one before. The files get the names of one timeline: pg_waldump reads only
    one, and in this chain the numbers alone say what follows what.
    """
    sources = [(path, True) for _, path in chain.files]
    if chain.partial:
        sources.append((chain.partial[1], False))
    if stop is not None:
        sources = sources[: max(0, stop // chain.size - chain.first + 2)]
    position = 0
    while position < len(sources):
        batch = sources[position : position + WINDOW]
        for offset, (path, whole) in enumerate(batch):
            number = chain.first + position + offset
            target = scratch / segment_name(chain.timeline, number, chain.size)
            if target.exists():
                continue
            if whole:
                unpack_segment(_still(path), target)
            else:
                target.write_bytes(_received(path).ljust(chain.size, b"\0"))
        begin = max(start, (chain.first + position) * chain.size)
        end = (chain.first + position + len(batch)) * chain.size
        yield scratch, begin, end
        if position + len(batch) >= len(sources):
            return
        keep = segment_name(chain.timeline, chain.first + position + len(batch) - 1, chain.size)
        for path in scratch.iterdir():
            if path.name != keep:
                path.unlink()
        position += len(batch) - 1


def _matches(pattern: re.Pattern, text: str) -> Iterator[tuple[int, re.Match]]:
    for line in text.splitlines():
        if match := pattern.search(line):
            yield parse_lsn(match[1]), match


def read_ahead(chain: Chain, start: int, goal: Goal, program: Path, work: Path) -> Reach:
    """Look for the goal in the WAL after `start`, and for what must not be replayed."""
    reach = Reach(found=goal.lsn is not None)
    scratch = Path(tempfile.mkdtemp(prefix=".backup-guard-wal-", dir=work))
    try:
        for folder, begin, end in _windows(chain, start, goal.lsn, scratch):

            def look(kind: str, pattern: re.Pattern, end: int = end) -> list:
                text = _waldump(program, folder, chain.timeline, kind, begin, end)  # noqa: B023
                return list(_matches(pattern, text))

            stop = goal.lsn
            if goal.name:
                named = [lsn for lsn, m in look("XLOG", _RESTORE_POINT) if m[2] == goal.name]
                stop = named[0] if named else None
            elif goal.lsn is None:
                for lsn, match in look("Transaction", _ENDED):
                    when = datetime.fromisoformat(match[2]).replace(tzinfo=timezone.utc)
                    if goal.time and when > goal.time:
                        stop = lsn
                        break
                    reach.last = (when, lsn)
            for lsn, match in look("Tablespace", _TABLESPACE):
                if (stop is None or lsn < stop) and (lsn, match[3]) not in reach.tablespaces:
                    reach.tablespaces.append((lsn, match[3]))
            if goal.lsn is not None and end > goal.lsn >= begin:
                records = [lsn for lsn, _ in look(None, _ANY)]
                before = [lsn for lsn in records if lsn < goal.lsn]
                reach.after = len(before) < len(records)
                reach.last = (None, before[-1]) if before else None
            reach.stop = stop
            if stop is not None and goal.lsn is None:
                reach.found = True
                break
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    return reach


_COMMIT = re.compile(r"tx:\s*(\d+), " + _LSN + r", .*?desc: COMMIT(?:_PREPARED (\d+):)? ")


def last_commits(
    chain: Chain, start: int, lsn: int, program: Path, work: Path
) -> list[tuple[int, int]]:
    """[(position, transaction)] of the commits in the last one or two segments before `lsn`."""
    first = max(chain.first, lsn // chain.size - 1)
    tail = replace(chain, first=first, files=chain.files[first - chain.first :])
    found: dict[int, int] = {}
    scratch = Path(tempfile.mkdtemp(prefix=".backup-guard-wal-", dir=work))
    try:
        for folder, begin, end in _windows(tail, start, lsn, scratch):
            text = _waldump(program, folder, chain.timeline, "Transaction", begin, end)
            for match in filter(None, map(_COMMIT.search, text.splitlines())):
                if (at := parse_lsn(match[2])) < lsn:
                    found[at] = int(match[3] or match[1])
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    return sorted(found.items())


def own_tablespaces(run: Run, data_dir: Path, program: Path) -> list[str]:
    """Folders of tablespaces that were created while this backup was being made."""
    info = read_wal_range(run.path / "backup_manifest", None)
    if info is None:
        raise WalError(f"backup {run.run_id}: backup_manifest does not say which WAL belongs to it")
    start, end = parse_lsn(info["start_lsn"]), parse_lsn(info["end_lsn"])
    text = _waldump(program, data_dir / "pg_wal", info["timeline"], "Tablespace", start, end)
    return [match[3] for _, match in _matches(_TABLESPACE, text)]


def tablespace_problem(folders: list[str]) -> str | None:
    """Replay creates these tablespaces where they were. That must be a new, empty folder."""
    for folder in folders:
        path = Path(folder)
        if not path.is_absolute():  # inside the data directory
            continue
        try:
            used = any(path.iterdir())
        except OSError:
            return (
                f"a tablespace in {folder} was created after the backup began, and replay creates "
                f"it there again: make that folder, empty and owned by the user that runs "
                "PostgreSQL, and try again; or start from a newer backup"
            )
        if used:
            return (
                f"a tablespace in {folder} was created after the backup began. Replay would use "
                "that folder, and it is not empty: it may belong to the original server. Start "
                "from a newer backup, choose an earlier moment, or restore on another machine"
            )
    return None


# ----------------------------------------------------------------------------- the plan


@dataclass
class Plan:
    chain: Chain
    settings: dict[str, str]
    lines: list[str] = field(default_factory=list)
    tablespaces: list[str] = field(default_factory=list)
    stop: int | None = None  # where replay stops, if that is known: later WAL is not needed
    archive: Archive | None = None

    @property
    def sealed(self) -> bool:
        """PostgreSQL fetches the WAL itself, and it cannot decrypt."""
        return any(is_sealed(_still(path)) for _, path in self.chain.files)


def consistent_at(run: Run) -> datetime | None:
    """The first moment that this backup can be recovered to."""
    return from_iso(run.data.get("consistent_at")) or run.finished_at


def choose_run(runs: list[Run], goal: Goal) -> Run | None:
    """The newest good physical backup from before the goal."""
    for run in reversed(runs):
        if run.type != "physical" or not is_good(run):
            continue
        end = backup_end(run)
        if goal.time and (ready := consistent_at(run)) and ready > goal.time:
            continue
        if goal.lsn is not None and end and end.end_lsn > goal.lsn:
            continue
        return run
    return None


def find_archive(run: Run, given: Path | None = None) -> Archive:
    """The WAL that belongs to a backup: in the storage folder, or fetched next to the run."""
    end = backup_end(run)
    if end is None:
        raise WalError(f"backup {run.run_id} does not say where it ends in the WAL")
    folder = given or run.path.parent / "wal" / end.system_id
    if given and given.name != end.system_id and (given / end.system_id).is_dir():
        folder = given / end.system_id
    if not folder.is_dir():
        raise WalError(f"there is no WAL of this cluster in {folder}")
    archive = Archive(folder)
    archive.system_id = end.system_id  # each segment is compared with it when it arrives
    return archive


def _end_of(chain: Chain) -> int:
    end = (chain.first + len(chain.files)) * chain.size
    return end + len(_received(chain.partial[1])) if chain.partial else end


def _hole(chain: Chain) -> str:
    return (
        f"; {chain.missing} is missing, and WAL after a hole cannot be used"
        if (chain.missing)
        else ""
    )


def make_plan(
    run: Run,
    archive: Archive,
    goal: Goal,
    program: Path,
    work: Path,
    covered_until: datetime | None = None,
) -> Plan:
    """Decide how to get from the backup to the goal. Raises WalError when there is no way.

    `covered_until` is the time up to which the archive is known to hold everything.
    """
    end = backup_end(run)
    chain = chain_after(run, archive, goal.timeline)
    if goal.lsn is not None and goal.lsn < end.end_lsn:
        raise WalError(
            f"{goal} is before the end of backup {run.run_id} ({format_lsn(end.end_lsn)}); "
            "start from an older one"
        )
    if goal.time and (ready := consistent_at(run)) and goal.time < ready:
        raise WalError(
            f"backup {run.run_id} was finished at {iso(ready)}, after {goal}; start from an "
            "older one"
        )
    if not chain:
        began = "" if chain.missing else ", and none after it"
        raise WalError(
            f"the first WAL after backup {run.run_id} is not in {archive.folder}{began}. WAL can "
            "be used only from backups that were made after receiving had begun"
        )
    last = _end_of(chain)
    if goal.lsn is not None and goal.lsn > last:
        raise WalError(f"the WAL ends at {format_lsn(last)}, before {goal}{_hole(chain)}")

    log.info("reading %d WAL file(s) up to %s", len(chain), goal)
    reach = read_ahead(chain, end.end_lsn, goal, program, work)
    lines = [f"{len(chain)} WAL file(s) follow this backup, up to {format_lsn(last)}"]
    target: dict[str, str] = {}
    if goal.lsn is not None:
        # A position is the end of what came before it, so what begins there is left out. When
        # nothing begins there or later, PostgreSQL has to stop after the last record instead.
        target = _stop_at(goal.lsn) if reach.after else _stop_after(reach.last)
    elif goal.name:
        if not reach.found:
            raise WalError(f"no restore point named {goal.name!r} after this backup{_hole(chain)}")
        target["recovery_target_name"] = goal.name
    elif goal.time and reach.found:
        target["recovery_target_time"] = goal.time.astimezone(timezone.utc).isoformat(sep=" ")
    elif goal.time:
        target = _quiet_end(goal, reach, chain, covered_until)
        lines.append("nothing was committed between the end of this WAL and that time")
    if goal.time:
        # A transaction that creates a tablespace may have begun, but nothing of it is needed.
        settled = reach.last[1] if reach.last else 0
        if unfinished := [t for t in reach.tablespaces if t[0] > settled]:
            target = _stop_at(unfinished[0][0])
            reach.tablespaces = [t for t in reach.tablespaces if t[0] < settled]
    if goal.lsn is not None or goal.name:
        pass
    elif reach.last:
        lines.append(f"last transaction before it: {reach.last[0].isoformat(sep=' ')}")
    else:
        lines.append("no transaction ended between the backup and that moment")
    folders = [folder for _, folder in reach.tablespaces]
    return Plan(chain, _settings(archive, chain, target), lines, folders, reach.stop, archive)


def _stop_at(lsn: int) -> dict[str, str]:
    return {"recovery_target_lsn": format_lsn(lsn), "recovery_target_inclusive": "off"}


def _stop_after(last: tuple[datetime | None, int] | None) -> dict[str, str]:
    """Stop after the record that begins there, or as soon as the backup is whole."""
    if last is None:
        return {"recovery_target": "immediate"}
    return {"recovery_target_lsn": format_lsn(last[1]), "recovery_target_inclusive": "on"}


def _quiet_end(
    goal: Goal, reach: Reach, chain: Chain, covered_until: datetime | None
) -> dict[str, str]:
    """No transaction ended after the goal, so PostgreSQL would say that it was not reached.

    When the archive is known to hold everything up to then, stopping at the last transaction
    gives exactly what the server held at that time.
    """
    if covered_until is None or covered_until < goal.time or chain.missing:
        until = (
            f"the last transaction in it ended at {iso(reach.last[0])}"
            if reach.last
            else ("no transaction ended in it")
        )
        known = f"; everything up to {iso(covered_until)} has arrived" if covered_until else ""
        raise WalError(
            f"the WAL does not reach {goal}: {until}{known}{_hole(chain)}. "
            "--to-latest recovers all there is"
        )
    return _stop_after(reach.last)


# ----------------------------------------------------------------------------- the settings


def fetch_command(folder: Path) -> str:
    """The restore_command. Plain sh and gunzip, so it works without backup-guard.

    PostgreSQL takes an exit code from 1 to 125 for "there is no such file", which is the normal
    end of the WAL. A damaged file must not look like that, so it gives 200, which stops recovery.
    """
    where = shlex.quote(str(folder)).replace("%", "%%")
    return (
        f"d={where}; "
        f'for f in "$d/%f.gz" "$d/{INCOMING}/%f.gz" "$d/%f.gz"; do '
        # A file that is gone after a failure was only moved, from incoming to the archive.
        'if [ -e "$f" ]; then gunzip -c "$f" > "%p" && exit 0; [ -e "$f" ] && exit 200; fi; done; '
        '[ -e "$d/%f" ] && cp "$d/%f" "%p"'
    )


def _settings(archive: Archive, chain: Chain, target: dict[str, str]) -> dict[str, str]:
    settings = {
        "restore_command": fetch_command(archive.folder.resolve()),
        # PostgreSQL accepts one target only, and the original server may have had one set.
        "recovery_target": "",
        "recovery_target_lsn": "",
        "recovery_target_name": "",
        "recovery_target_time": "",
        "recovery_target_xid": "",
        "recovery_target_inclusive": "on",
        "recovery_target_timeline": str(chain.timeline),
        "recovery_target_action": "promote",
    }
    # The chosen one comes last: even an empty target is refused after one that is set.
    return {k: v for k, v in settings.items() if k not in target} | target


def config_lines(settings: dict[str, str]) -> str:
    def quoted(value: str) -> str:
        if "\n" in value or "\r" in value:
            raise WalError("a path or name with a line break cannot be written to the settings")
        return "'" + value.replace("\\", "\\\\").replace("'", "''") + "'"

    return "".join(f"{name} = {quoted(value)}\n" for name, value in settings.items())


def _readable_wal(plan: Plan, data_dir: Path) -> Path:
    """Decrypt the WAL that is needed into the new data directory, for PostgreSQL to fetch it."""
    chain = plan.chain
    needed = chain.files
    if plan.stop is not None:  # one more, because the record at the end may reach into it
        needed = needed[: max(0, plan.stop // chain.size - chain.first + 2)]
    folder = data_dir / READABLE_WAL
    folder.mkdir(mode=0o700)
    size = sum(_still(path).stat().st_size for _, path in needed)
    if (free := shutil.disk_usage(folder).free) < size:
        raise WalError(
            f"the decrypted WAL needs {human_size(size)} in {folder}, {human_size(free)} is free"
        )
    for name, path in needed:
        target = folder / f"{name}.gz"
        with open_file(_still(path)) as source, target.open("wb") as out:
            shutil.copyfileobj(source, out, 1024 * 1024)
    for path in plan.archive.history_files().values():
        shutil.copyfile(path, folder / path.name)
    return folder


def install(plan: Plan, data_dir: Path) -> None:
    """Make an unpacked cluster ready to recover: the unfinished segment and the signal file.

    The unfinished segment has to have its full size, or PostgreSQL refuses it. It goes straight
    to pg_wal, where PostgreSQL looks after it has asked for the finished one in vain.
    """
    if plan.chain.partial:
        name, path = plan.chain.partial
        target = data_dir / "pg_wal" / name
        received = _received(path)
        # The backup has a part of its last segment, too. Keep whichever goes further.
        if not target.exists() or len(received) > len(target.read_bytes().rstrip(b"\0")):
            target.write_bytes(received.ljust(plan.chain.size, b"\0"))
            target.chmod(0o600)
    if plan.sealed:
        plan.settings["restore_command"] = fetch_command(_readable_wal(plan, data_dir))
    # A backup of a standby would go on being one, and never stop at the goal.
    (data_dir / "standby.signal").unlink(missing_ok=True)
    (data_dir / "recovery.signal").touch(mode=0o600)
