"""Health of the backup set: is there a recent good backup, and did it restore?"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from .config import Config
from .durations import human_duration, human_size, parse_duration
from .manifest import LATEST_RESTORE_TEST, Run, from_iso, list_runs, utcnow
from .retention import is_good


@dataclass
class Health:
    ok: bool
    problems: list[str] = field(default_factory=list)
    last_good: Run | None = None
    last_run: Run | None = None
    last_restore_test: dict[str, Any] | None = None
    runs: list[Run] = field(default_factory=list)
    checked_at: datetime = field(default_factory=utcnow)

    @property
    def total_size(self) -> int:
        return sum(r.size_bytes for r in self.runs)

    def summary_lines(self) -> list[str]:
        now = self.checked_at
        lines = []
        if self.last_good:
            age = human_duration((now - self.last_good.started_at).total_seconds())
            lines.append(
                f"Last good backup: {self.last_good.run_id} ({age} ago, "
                f"{human_size(self.last_good.size_bytes)})"
            )
        else:
            lines.append("Last good backup: none")
        rt = self.last_restore_test
        if rt:
            finished = from_iso(rt.get("finished_at"))
            age = human_duration((now - finished).total_seconds()) if finished else "?"
            state = "passed" if rt.get("ok") else "FAILED"
            lines.append(
                f"Last restore test: {state}, backup {rt['run_id']}, "
                f"took {human_duration(rt.get('duration_s', 0))}, {age} ago"
            )
        else:
            lines.append("Last restore test: never")
        lines.append(f"Backups kept: {len(self.runs)}, {human_size(self.total_size)} in total")
        return lines

    def as_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "problems": self.problems,
            "checked_at": self.checked_at.isoformat(timespec="seconds"),
            "last_good_backup": self.last_good.run_id if self.last_good else None,
            "last_run": self.last_run.run_id if self.last_run else None,
            "last_run_status": self.last_run.status if self.last_run else None,
            "last_restore_test": self.last_restore_test,
            "backups": len(self.runs),
            "total_bytes": self.total_size,
        }


def latest_restore_test(runs: list[Run], storage: Path | None = None) -> dict[str, Any] | None:
    tests = [r.restore_test for r in runs if r.restore_test]
    if storage is not None and (storage / LATEST_RESTORE_TEST).is_file():
        try:
            tests.append(json.loads((storage / LATEST_RESTORE_TEST).read_text()))
        except json.JSONDecodeError:
            pass
    return max(tests, key=lambda t: t.get("finished_at") or "", default=None)


def restore_test_due(cfg: Config, runs: list[Run], now: datetime | None = None) -> bool:
    if not cfg.restore_test or not cfg.restore_test.enabled:
        return False
    last = latest_restore_test(runs, cfg.backup.storage)
    if not last or not last.get("finished_at"):
        return True
    # A little slack so a daily cycle that runs a few seconds early still tests.
    every = parse_duration(cfg.restore_test.every) - timedelta(minutes=5)
    return (now or utcnow()) - from_iso(last["finished_at"]) >= every


def check_health(cfg: Config, now: datetime | None = None) -> Health:
    now = now or utcnow()
    runs = list_runs(cfg.backup.storage)
    good = [r for r in runs if is_good(r)]
    health = Health(ok=True, runs=runs, checked_at=now)
    health.last_run = runs[-1] if runs else None
    health.last_good = good[-1] if good else None
    health.last_restore_test = latest_restore_test(runs, cfg.backup.storage)
    stale_after = timedelta(hours=cfg.alerts.stale_after_hours)

    if not health.last_good:
        health.problems.append("no good backup exists")
    elif now - health.last_good.started_at > stale_after:
        age = human_duration((now - health.last_good.started_at).total_seconds())
        health.problems.append(
            f"newest good backup is {age} old (limit {cfg.alerts.stale_after_hours:g}h)"
        )

    if health.last_run and not is_good(health.last_run):
        detail = "; ".join(health.last_run.data.get("errors", [])[:2]) or health.last_run.status
        verify = health.last_run.data.get("verify") or {}
        if verify and not verify.get("ok"):
            detail = "; ".join(verify.get("problems", [])[:2])
        health.problems.append(f"newest run {health.last_run.run_id} is not good: {detail}")

    for run in runs:
        verify = run.data.get("verify") or {}
        if run is not health.last_run and verify and not verify.get("ok"):
            health.problems.append(f"run {run.run_id} failed verification")

    if cfg.restore_test and cfg.restore_test.enabled:
        rt = health.last_restore_test
        limit = parse_duration(cfg.restore_test.every) * 1.5 + timedelta(hours=1)
        if rt is None:
            if health.last_good and now - health.runs[0].started_at > limit:
                health.problems.append("no restore test has ever run")
        else:
            if not rt.get("ok"):
                health.problems.append(f"last restore test (backup {rt['run_id']}) failed")
            finished = from_iso(rt.get("finished_at"))
            if finished and now - finished > limit:
                health.problems.append(
                    f"last restore test was {human_duration((now - finished).total_seconds())} ago"
                )

    health.ok = not health.problems
    return health
