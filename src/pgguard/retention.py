"""Retention: keep N daily, weekly and monthly backups, delete the rest safely.

Safety rules, in order:

1. If the newest run failed (or failed verification), delete nothing.
   A broken backup job must never also eat the backups you still have.
2. Always keep the newest `keep_last` good runs, whatever their age.
3. For daily, weekly and monthly, keep the newest good run in each of the
   newest N days / ISO weeks / months that have a good run. Counting only
   periods that have backups means a job that stopped for a month does not
   cause old backups to expire.
4. Failed runs older than the newest good run are deleted.
5. Unfinished (.partial) folders older than a day are deleted; they are
   left over from a crash.
6. Folders whose names are not run ids are never touched.
"""

from __future__ import annotations

import logging
import shutil
from collections import OrderedDict
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from .config import RetentionConfig
from .manifest import Run

log = logging.getLogger(__name__)

STALE_PARTIAL_AGE = timedelta(days=1)


def is_good(run: Run) -> bool:
    if not run.ok:
        return False
    verify = run.data.get("verify")
    return not (verify and not verify.get("ok"))


@dataclass
class PrunePlan:
    keep: dict[str, list[str]] = field(default_factory=dict)
    delete: list[tuple[Run, str]] = field(default_factory=list)
    paused: str | None = None

    def kept_because(self, run_id: str) -> list[str]:
        return self.keep.get(run_id, [])


def _bucketed(runs: Iterable[Run], key: Callable[[datetime], tuple]) -> list[Run]:
    """Newest run per bucket, newest bucket first."""
    buckets: OrderedDict[tuple, Run] = OrderedDict()
    for run in sorted(runs, key=lambda r: r.run_id, reverse=True):
        bucket = key(run.started_at)
        if bucket not in buckets:
            buckets[bucket] = run
    return list(buckets.values())


def plan_prune(runs: list[Run], policy: RetentionConfig, now: datetime) -> PrunePlan:
    plan = PrunePlan()
    finished = sorted((r for r in runs if r.status != "partial"), key=lambda r: r.run_id)
    good = [r for r in finished if is_good(r)]

    for run in runs:
        if run.status == "partial":
            if now - run.started_at > STALE_PARTIAL_AGE:
                plan.delete.append((run, "unfinished run older than a day"))
            else:
                plan.keep.setdefault(run.run_id, []).append("unfinished, may still be running")

    if not good:
        plan.paused = "no good backup exists yet; nothing deleted"
        plan.delete = [d for d in plan.delete if d[0].status == "partial"]
        for run in finished:
            plan.keep.setdefault(run.run_id, []).append("pruning paused")
        return plan

    if finished and not is_good(finished[-1]):
        plan.paused = f"newest run {finished[-1].run_id} is not good; nothing deleted"
        plan.delete = [d for d in plan.delete if d[0].status == "partial"]
        for run in finished:
            plan.keep.setdefault(run.run_id, []).append("pruning paused")
        return plan

    def mark(selected: Iterable[Run], reason: str) -> None:
        for run in selected:
            plan.keep.setdefault(run.run_id, []).append(reason)

    newest_first = list(reversed(good))
    mark(newest_first[: policy.keep_last], "newest")
    mark(_bucketed(good, lambda d: (d.year, d.month, d.day))[: policy.daily], "daily")
    mark(_bucketed(good, lambda d: tuple(d.isocalendar())[:2])[: policy.weekly], "weekly")
    mark(_bucketed(good, lambda d: (d.year, d.month))[: policy.monthly], "monthly")

    newest_good_id = good[-1].run_id
    for run in finished:
        if run.run_id in plan.keep:
            continue
        if is_good(run):
            plan.delete.append((run, "outside retention"))
        elif run.run_id < newest_good_id:
            plan.delete.append((run, f"{run.status} run, a newer good backup exists"))
        else:  # pragma: no cover - newest run is good here, so this cannot happen
            plan.keep.setdefault(run.run_id, []).append("failed but newest")
    return plan


def apply_prune(plan: PrunePlan, dry_run: bool = False) -> list[str]:
    deleted = []
    for run, reason in plan.delete:
        if dry_run:
            log.info("would delete %s (%s)", run.path.name, reason)
        else:
            shutil.rmtree(run.path)
            log.info("deleted %s (%s)", run.path.name, reason)
        deleted.append(run.path.name)
    if plan.paused:
        log.warning("prune: %s", plan.paused)
    return deleted
