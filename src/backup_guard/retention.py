"""Retention: keep N daily, weekly and monthly backups, delete the rest safely.

Each server and each kind of backup (logical, physical) is handled on its own, so two
servers that share a folder never use up each other's places. The safety rules:

1. Nothing is deleted while something looks wrong: the newest run is not good, the latest
   restore test failed, or a run is dated in the future because a clock was wrong.
   A broken backup job must never also eat the backups you still have.
2. The newest `keep_last` good runs always stay, whatever their age, and so does the newest
   run that passed a restore test.
3. For daily, weekly and monthly, keep the newest good run in each of the newest N
   days / ISO weeks / months that have a good run. Counting only periods that have
   backups means a job that stopped for a month does not cause old backups to expire.
4. A run that failed a later check (damaged file, failed restore test) does not take the
   place of a good one, but it stays as long as it would have stayed undamaged: part of it
   may still be the only copy of something.
5. Runs whose backup job failed are deleted once a newer good run exists.
6. Unfinished (.partial) folders older than a day are deleted; a crash left them behind.
7. Runs without a readable manifest, and folders whose names are not run ids, are never
   touched.
8. A run stays as long as a run that is kept builds on it. With incremental backups, the weekly
   and monthly places go to full ones, so that a kept week is one backup and not seven.
"""

from __future__ import annotations

import logging
import os
import shutil
from collections import OrderedDict, defaultdict
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

from .config import RetentionConfig
from .manifest import PARTIAL_SUFFIX, Run, ancestors, is_good, parse_run_id

log = logging.getLogger(__name__)

STALE_PARTIAL_AGE = timedelta(days=1)
CLOCK_TOLERANCE = timedelta(minutes=10)
TRASH_PREFIX = ".deleting-"


@dataclass
class PrunePlan:
    keep: dict[str, list[str]] = field(default_factory=dict)
    delete: list[tuple[Run, str]] = field(default_factory=list)
    paused: str | None = None

    def kept_because(self, run_id: str) -> list[str]:
        return self.keep.get(run_id, [])


def restore_failed(run: Run) -> bool:
    return bool(run.restore_test) and not run.restore_test.get("ok")


def _bucketed(
    runs: Iterable[Run], key: Callable[[datetime], tuple], prefer_full: bool = False
) -> list[Run]:
    """Newest run per bucket, newest bucket first."""
    buckets: OrderedDict[tuple, Run] = OrderedDict()
    for run in sorted(runs, key=lambda r: r.run_id, reverse=True):
        bucket = key(run.started_at)
        if bucket not in buckets or (
            prefer_full and buckets[bucket].parent_id and not run.parent_id
        ):
            buckets[bucket] = run
    return list(buckets.values())


def _slots(runs: list[Run], policy: RetentionConfig) -> dict[str, list[str]]:
    kept: dict[str, list[str]] = {}

    def mark(selected: Iterable[Run], reason: str) -> None:
        for run in selected:
            kept.setdefault(run.run_id, []).append(reason)

    mark(sorted(runs, key=lambda r: r.run_id)[-policy.keep_last :], "newest")
    mark(_bucketed(runs, lambda d: (d.year, d.month, d.day))[: policy.daily], "daily")
    weeks = _bucketed(runs, lambda d: tuple(d.isocalendar())[:2], prefer_full=True)
    mark(weeks[: policy.weekly], "weekly")
    months = _bucketed(runs, lambda d: (d.year, d.month), prefer_full=True)
    mark(months[: policy.monthly], "monthly")
    return kept


def _pause_reason(finished: list[Run], usable: list[Run], now: datetime) -> str | None:
    if not usable:
        return "no good backup exists yet; nothing deleted"
    newest = finished[-1]
    if newest.started_at > now + CLOCK_TOLERANCE:
        return f"run {newest.run_id} is dated in the future; nothing deleted"
    if not is_good(newest):
        return f"newest run {newest.run_id} is not good; nothing deleted"
    tested = [r for r in finished if r.restore_test]
    if tested:
        last = max(tested, key=lambda r: r.restore_test.get("finished_at") or "")
        if restore_failed(last):
            return f"the last restore test (run {last.run_id}) failed; nothing deleted"
    return None


def _plan_group(runs: list[Run], policy: RetentionConfig, now: datetime) -> PrunePlan:
    """Finished runs of one server and one kind."""
    plan = PrunePlan()
    finished = sorted(runs, key=lambda r: r.run_id)
    usable = [r for r in finished if is_good(r) and not restore_failed(r)]

    plan.paused = _pause_reason(finished, usable, now)
    if plan.paused:
        plan.keep = {r.run_id: ["pruning paused"] for r in finished}
        return plan

    plan.keep = _slots(usable, policy)
    proven = [r for r in usable if r.restore_test]
    if proven:
        plan.keep.setdefault(proven[-1].run_id, []).append("newest restore-tested")
    # Where would each run stand if the runs that failed a later check were still fine?
    as_if_fine = _slots([r for r in finished if r.ok], policy)

    for run in finished:
        if run.run_id in plan.keep:
            continue
        if run.ok:
            if run in usable or run.run_id not in as_if_fine:
                plan.delete.append((run, "outside retention"))
            else:
                plan.keep[run.run_id] = ["failed a later check, kept for its age"]
        else:
            plan.delete.append((run, f"{run.status} run, a newer good backup exists"))
    _keep_what_is_needed(plan, finished)
    return plan


def _keep_what_is_needed(plan: PrunePlan, runs: list[Run]) -> None:
    for run in [r for r in runs if r.run_id in plan.keep]:
        for needed in ancestors(run, runs):
            plan.keep.setdefault(needed.run_id, [f"needed by {run.run_id}"])
    plan.delete = [(run, why) for run, why in plan.delete if run.run_id not in plan.keep]
    if any(run.parent_id for run, _ in plan.delete):
        # Those that need others go first, so that no moment leaves one without its beginning.
        plan.delete.sort(key=lambda item: item[0].run_id, reverse=True)


def plan_prune(
    runs: list[Run], policy: RetentionConfig | Callable[[str], RetentionConfig], now: datetime
) -> PrunePlan:
    """Decide what to delete. `policy` may be a function that takes the kind of backup."""
    total = PrunePlan()
    groups: dict[tuple[str, str], list[Run]] = defaultdict(list)
    for run in runs:
        if run.status == "partial":
            if now - parse_run_id(run.run_id) > STALE_PARTIAL_AGE:
                total.delete.append((run, "unfinished run older than a day"))
            else:
                total.keep[run.run_id] = ["unfinished, may still be running"]
        elif run.status == "unreadable":
            total.keep[run.run_id] = ["manifest cannot be read; check it by hand"]
        else:
            groups[(run.source_key, run.type)].append(run)

    paused = []
    for (_source, kind), members in sorted(groups.items()):
        plan = _plan_group(members, policy(kind) if callable(policy) else policy, now)
        total.keep.update(plan.keep)
        total.delete += plan.delete
        if plan.paused:
            paused.append(plan.paused)
    if not groups:
        paused.append("no good backup exists yet; nothing deleted")
    total.paused = "; ".join(paused) or None
    return total


def _is_trash(path: Path) -> bool:
    try:
        parse_run_id(path.name.removeprefix(TRASH_PREFIX).removesuffix(PARTIAL_SUFFIX))
    except ValueError:
        return False
    return path.name.startswith(TRASH_PREFIX) and path.is_dir() and not path.is_symlink()


def delete_run(run: Run) -> None:
    """Delete a run folder. It is renamed first, so a crash halfway cannot leave a folder
    that still looks like a good backup."""
    if run.path.is_symlink():
        raise OSError(f"{run.path.name} is a link; delete it by hand")
    trash = run.path.with_name(TRASH_PREFIX + run.path.name)
    os.rename(run.path, trash)
    shutil.rmtree(trash)


def empty_trash(storage: Path) -> None:
    """Finish deletions that were interrupted."""
    for child in storage.iterdir():
        if child.name.startswith(TRASH_PREFIX) and _is_trash(child):
            shutil.rmtree(child)


def apply_prune(plan: PrunePlan, dry_run: bool = False) -> tuple[list[str], list[str]]:
    """Returns (deleted names, errors). One folder that cannot be deleted stops nothing else."""
    deleted: list[str] = []
    errors: list[str] = []
    still_there: set[str] = set()
    doomed = [run for run, _ in plan.delete]
    for run, reason in plan.delete:
        if run.run_id in still_there:
            continue  # one that builds on it could not be deleted
        if dry_run:
            log.info("would delete %s (%s)", run.path.name, reason)
        else:
            try:
                delete_run(run)
            except OSError as exc:
                log.error("cannot delete %s: %s", run.path.name, exc)
                errors.append(f"cannot delete {run.path.name}: {exc}")
                still_there |= {r.run_id for r in ancestors(run, doomed)}
                continue
            log.info("deleted %s (%s)", run.path.name, reason)
        deleted.append(run.path.name)
    if plan.paused:
        log.warning("prune: %s", plan.paused)
    return deleted, errors
