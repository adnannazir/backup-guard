"""Prometheus metrics: a text file for node_exporter, or a small HTTP server."""

from __future__ import annotations

import logging
import shutil
import threading
from collections.abc import Callable
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from . import __version__
from .config import Config
from .manifest import from_iso, is_good
from .status import Health, KindHealth, WalHealth, check_health

log = logging.getLogger(__name__)

CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"


class _Page:
    def __init__(self) -> None:
        self._families: dict[str, list[str]] = {}

    def add(self, name: str, help_text: str, value: float | int | bool | None, **labels) -> None:
        if value is None:
            return
        family = self._families.setdefault(
            name, [f"# HELP backup_guard_{name} {help_text}", f"# TYPE backup_guard_{name} gauge"]
        )
        text = ",".join(f'{key}="{_escape(str(val))}"' for key, val in labels.items())
        family.append(f"backup_guard_{name}{{{text}}} {float(value):.10g}")

    def text(self) -> str:
        return "\n".join(line for lines in self._families.values() for line in lines) + "\n"


def _escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _stamp(when: datetime | str | None) -> float | None:
    when = from_iso(when) if isinstance(when, str) else when
    return when.timestamp() if when else None


def _add_test(page: _Page, prefix: str, what: str, test: dict[str, Any] | None, **labels) -> None:
    if not test:
        return
    page.add(f"{prefix}_success", f"1 if the last {what} passed.", bool(test.get("ok")), **labels)
    when = _stamp(test.get("finished_at"))
    page.add(f"{prefix}_timestamp_seconds", f"When the last {what} finished.", when, **labels)
    took = test.get("duration_s")
    page.add(f"{prefix}_duration_seconds", f"How long the last {what} took.", took, **labels)


def _add_kind(page: _Page, kind: KindHealth, labels: dict[str, str]) -> None:
    good, last = kind.last_good, kind.last_run
    runs = [r for r in kind.runs if is_good(r)]
    page.add("backups", "Good backups kept locally.", len(runs), **labels)
    size = sum(r.size_bytes for r in kind.runs)
    page.add("backups_bytes", "Size of all local backups.", size, **labels)
    if last:
        page.add("last_run_success", "1 if the newest run is good.", is_good(last), **labels)
        when = _stamp(last.started_at)
        page.add("last_run_timestamp_seconds", "When the newest run started.", when, **labels)
    if good:
        when = _stamp(good.started_at)
        page.add("last_good_timestamp_seconds", "Start of the newest good run.", when, **labels)
        page.add("last_good_bytes", "Size of the newest good run.", good.size_bytes, **labels)
        took = good.data.get("duration_s")
        page.add("last_good_duration_seconds", "How long that run took.", took, **labels)
        for entry in good.files:
            if entry.get("kind") == "dump":
                page.add(
                    "database_dump_bytes",
                    "Size of each database in the newest good run.",
                    entry.get("size"),
                    **labels,
                    database=entry.get("database"),
                )
    _add_test(page, "last_restore_test", "restore test", kind.last_restore_test, **labels)
    _add_test(page, "last_offsite_test", "off-site restore test", kind.last_remote_test, **labels)
    if kind.remote:
        when = _stamp(kind.remote.get("backup_started_at"))
        what = "Start of the newest run that is off-site."
        page.add("last_offsite_timestamp_seconds", what, when, **labels)
        page.add("last_offsite_bytes", "Its size off-site.", kind.remote.get("size"), **labels)


def _add_wal(page: _Page, wal: WalHealth, labels: dict[str, str]) -> None:
    key, title = wal.key, wal.title
    complete = f"Up to when all {title} has been received."
    page.add(f"{key}_received_timestamp_seconds", complete, _stamp(wal.until), **labels)
    page.add(f"{key}_behind_bytes", f"{title} that is not here yet.", wal.behind_bytes, **labels)
    page.add(f"{key}_archive_bytes", f"Size of the {title} kept here.", wal.size_bytes, **labels)
    start = _stamp(wal.since)
    page.add("recovery_window_start_timestamp_seconds", "Earliest moment.", start, **labels)
    text = f"1 if {title} after the newest {wal.kind} backup has no hole."
    page.add(f"{key}_complete", text, not wal.missing, **labels)
    _add_test(page, "last_recovery_test", "recovery test", wal.last_test, **labels)
    when = _stamp(wal.offsite_at)
    text = f"Last off-site copy of {title}."
    page.add(f"{key}_last_offsite_timestamp_seconds", text, when, **labels)


def render_metrics(cfg: Config, health: Health) -> str:
    page = _Page()
    base = {"server": cfg.alerts.label or cfg.source.key}
    engine = cfg.source.engine
    page.add("info", "Version and engine.", 1, **base, version=__version__, engine=engine)
    page.add("healthy", "1 if `backup-guard status` finds no problem.", health.ok, **base)
    page.add("problems", "Number of problems found.", len(health.problems), **base)
    page.add("checked_timestamp_seconds", "When this was made.", _stamp(health.checked_at), **base)
    try:
        free = shutil.disk_usage(cfg.backup.storage).free
        page.add("storage_free_bytes", "Free space where backups are stored.", free, **base)
    except OSError:
        pass
    for kind in health.kinds.values():
        _add_kind(page, kind, {**base, "type": kind.kind})
    if health.wal:
        _add_wal(page, health.wal, base)
    return page.text()


def write_textfile(cfg: Config, health: Health, path: Path) -> None:
    """Replace the file in one step, so node_exporter never reads half of it."""
    tmp = path.with_name(f"{path.name}.{threading.get_ident()}.tmp")
    tmp.write_text(render_metrics(cfg, health))
    tmp.chmod(0o644)
    tmp.replace(path)


def serve(cfg: Config, listen: str, health: Callable[[], Health] | None = None):
    """Answer /metrics and /healthz in the background. Returns the server."""
    host, _, port = listen.rpartition(":")
    look = health or (lambda: check_health(cfg))

    class Handler(BaseHTTPRequestHandler):
        server_version = "backup-guard"
        sys_version = ""
        timeout = 15

        def do_GET(self) -> None:
            path = self.path.split("?", 1)[0]
            try:
                if path == "/metrics":
                    self._answer(200, render_metrics(cfg, look()), CONTENT_TYPE)
                elif path == "/healthz":
                    ok = look().ok  # details stay out: this may be reachable by anyone
                    self._answer(200 if ok else 503, "ok\n" if ok else "problems found\n")
                else:
                    self._answer(404, "see /metrics or /healthz\n")
            except OSError as exc:
                log.warning("metrics: %s", exc)

        do_HEAD = do_GET

        def _answer(self, code: int, text: str, kind: str = "text/plain; charset=utf-8") -> None:
            body = text.encode()
            self.send_response(code)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def log_message(self, format: str, *args) -> None:
            log.debug("metrics: " + format, *args)

    class Server(ThreadingHTTPServer):
        daemon_threads = True

    if ":" in host:
        import socket

        Server.address_family = socket.AF_INET6
    server = Server((host.strip("[]"), int(port)), Handler)
    threading.Thread(target=server.serve_forever, name="metrics", daemon=True).start()
    log.info("metrics on http://%s/metrics", listen)
    return server
