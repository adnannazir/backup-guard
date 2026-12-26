"""Terminal status table and a static HTML report."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from jinja2 import Environment, PackageLoader

from . import __version__
from .durations import human_duration, human_size
from .engine import engine_for
from .manifest import Run, from_iso, is_good, write_json_atomic
from .status import Health, KindHealth


def _state(run: Run) -> str:
    if is_good(run):
        return "ok"
    return "damaged" if run.ok else run.status


def run_rows(health: Health) -> list[dict[str, Any]]:
    rows = []
    for run in reversed(health.runs):
        test = run.restore_test
        verify = run.data.get("verify") or {}
        copy = run.data.get("remote")
        errors = run.data.get("errors", []) + (verify.get("problems") or [])
        errors += [run.broken] if run.broken else []
        rows.append(
            {
                "run_id": run.run_id,
                "type": "changes" if run.parent_id else run.type,
                "status": _state(run),
                "good": is_good(run),
                "databases": len(run.data.get("databases") or []),
                "size": human_size(run.size_bytes),
                "duration": human_duration(run.data.get("duration_s", 0)),
                "verified": "yes" if verify.get("ok") else ("FAILED" if verify else "-"),
                "restore": ("passed" if test["ok"] else "FAILED") if test else "-",
                "restore_time": human_duration(test.get("duration_s", 0)) if test else "",
                "offsite": "yes" if copy else "-",
                "errors": list(dict.fromkeys(errors)),
            }
        )
    return rows


def render_text(health: Health) -> str:
    out = [("HEALTHY" if health.ok else "PROBLEMS FOUND"), ""]
    out += [f"  ! {p}" for p in health.problems]
    if health.problems:
        out.append("")
    out += health.summary_lines()
    out.append("")
    columns = [
        ("RUN", "run_id"),
        ("STATUS", "status"),
        ("DBS", "databases"),
        ("SIZE", "size"),
        ("TOOK", "duration"),
        ("VERIFIED", "verified"),
        ("RESTORE TEST", "restore"),
    ]
    if len(health.kinds) > 1:
        columns.insert(1, ("TYPE", "type"))
    if health.remote_on:
        columns.append(("OFF-SITE", "offsite"))
    table = [[title for title, _ in columns]]
    for row in run_rows(health):
        row["restore"] = f"{row['restore']} {row['restore_time']}".strip()
        table.append([str(row[key]) for _, key in columns])
    widths = [max(len(line[i]) for line in table) for i in range(len(columns))]
    for line in table:
        cells = (text.ljust(width) for text, width in zip(line, widths, strict=True))
        out.append("  ".join(cells).rstrip())
    if len(table) == 1:
        out.append("(no backups yet)")
    return "\n".join(out)


def _card(health: Health, kind: KindHealth) -> list[dict[str, Any]]:
    """The tiles for one kind of backup: a figure, a label, and whether it is fine."""

    def ago(when) -> str:
        return f"{human_duration((health.checked_at - when).total_seconds())} ago" if when else ""

    def tested(result: dict[str, Any] | None, label: str) -> dict[str, Any]:
        if not result:
            return {"label": label, "figure": "never", "note": "", "state": "none"}
        return {
            "label": label,
            "figure": "passed" if result.get("ok") else "FAILED",
            "note": f"in {human_duration(result.get('duration_s', 0))}, "
            f"{ago(from_iso(result.get('finished_at')))}",
            "state": "ok" if result.get("ok") else "bad",
        }

    good, copy = kind.last_good, kind.remote
    tiles = [
        {
            "label": "Last good backup",
            "figure": ago(good.started_at) if good else "none",
            "note": f"{human_size(good.size_bytes)}, took "
            f"{human_duration(good.data.get('duration_s', 0))}"
            if good
            else "",
            "state": "ok" if good else "bad",
        },
        tested(kind.last_restore_test, "Last restore test"),
    ]
    if health.remote_on:
        tiles.append(
            {
                "label": "Last off-site copy",
                "figure": ago(from_iso(copy.get("uploaded_at"))) if copy else "none",
                "note": f"{human_size(copy.get('size', 0))}, "
                f"{'encrypted' if copy.get('encrypted') else 'not encrypted'}"
                if copy
                else "",
                "state": "ok" if copy else "none",
            }
        )
        if kind.last_remote_test:
            tiles.append(tested(kind.last_remote_test, "Off-site restore test"))
    wal = health.wal
    if wal and (kind is health.main if wal.key == "binlog" else kind.kind == wal.kind):
        whole = wal.since and wal.seen_at and not wal.missing
        note = f"from {wal.since:%Y-%m-%d %H:%M}" if wal.since else "not yet"
        tiles.append(
            {
                "label": "Recovery to any moment",
                "figure": f"until {ago(wal.seen_at)}" if whole else "not possible",
                "note": f"has a hole at {wal.missing}" if wal.missing else note,
                "state": "ok" if whole else "bad",
            }
        )
        tiles.append(tested(wal.last_test, "Last recovery test"))
    count, size = len(kind.runs), human_size(sum(r.size_bytes for r in kind.runs))
    tiles.append({"label": "Kept here", "figure": str(count), "note": size, "state": "ok"})
    return tiles


def render_html(health: Health, label: str = "") -> str:
    env = Environment(loader=PackageLoader("backup_guard", "templates"), autoescape=True)
    return env.get_template("report.html.j2").render(
        health=health,
        rows=run_rows(health),
        kinds=[(kind, _card(health, kind)) for kind in health.kinds.values()],
        label=label,
        version=__version__,
        engine=engine_for(health.engine).title,
        generated=health.checked_at.strftime("%Y-%m-%d %H:%M UTC"),
        human_duration=human_duration,
    )


def write_report(health: Health, path: Path, label: str = "") -> None:
    """Write the page and status.json, readable by a web server running as another user."""
    if not path.parent.is_dir():
        path.parent.mkdir(parents=True)
        path.parent.chmod(0o755)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(render_html(health, label), encoding="utf-8")
    tmp.chmod(0o644)
    tmp.replace(path)
    write_json_atomic(path.with_name("status.json"), health.as_dict(), mode=0o644)
