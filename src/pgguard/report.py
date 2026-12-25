"""Terminal status table and a static HTML report."""

from __future__ import annotations

from pathlib import Path

from jinja2 import Environment, PackageLoader

from . import __version__
from .durations import human_duration, human_size
from .manifest import write_json_atomic
from .retention import is_good
from .status import Health


def run_rows(health: Health) -> list[dict]:
    rows = []
    for run in reversed(health.runs):
        rt = run.restore_test
        verify = run.data.get("verify") or {}
        rows.append(
            {
                "run_id": run.run_id,
                "status": "ok"
                if is_good(run)
                else run.status
                if run.status != "ok"
                else "verify failed",
                "good": is_good(run),
                "databases": len([f for f in run.files if f.get("kind") == "dump"]),
                "size": human_size(run.size_bytes),
                "duration": human_duration(run.data.get("duration_s", 0)),
                "verified": "yes" if verify.get("ok") else ("FAILED" if verify else "-"),
                "restore": ("passed" if rt["ok"] else "FAILED") if rt else "-",
                "restore_time": human_duration(rt.get("duration_s", 0)) if rt else "",
                "errors": run.data.get("errors", []) + (verify.get("problems") or []),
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
    headers = ["RUN", "STATUS", "DBS", "SIZE", "TOOK", "VERIFIED", "RESTORE TEST"]
    rows = [
        [
            r["run_id"],
            r["status"],
            str(r["databases"]),
            r["size"],
            r["duration"],
            r["verified"],
            f"{r['restore']} {r['restore_time']}".strip(),
        ]
        for r in run_rows(health)
    ]
    widths = [
        max(len(h), *(len(row[i]) for row in rows)) if rows else len(h)
        for i, h in enumerate(headers)
    ]
    out.append("  ".join(h.ljust(w) for h, w in zip(headers, widths, strict=True)))
    for row in rows:
        out.append("  ".join(c.ljust(w) for c, w in zip(row, widths, strict=True)))
    if not rows:
        out.append("(no backups yet)")
    return "\n".join(out)


def render_html(health: Health, label: str = "") -> str:
    env = Environment(loader=PackageLoader("pgguard", "templates"), autoescape=True)
    template = env.get_template("report.html.j2")
    return template.render(
        health=health,
        rows=run_rows(health),
        summary=health.summary_lines(),
        restore=health.last_restore_test,
        label=label,
        version=__version__,
        generated=health.checked_at.strftime("%Y-%m-%d %H:%M UTC"),
        human_duration=human_duration,
    )


def write_report(health: Health, path: Path, label: str = "") -> None:
    """Write the page and status.json, readable by a web server running as another user."""
    if not path.parent.is_dir():
        path.parent.mkdir(parents=True)
        path.parent.chmod(0o755)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(render_html(health, label))
    tmp.chmod(0o644)
    tmp.replace(path)
    write_json_atomic(path.with_name("status.json"), health.as_dict(), mode=0o644)
