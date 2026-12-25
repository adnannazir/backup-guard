"""Alerts: email, Slack, generic webhook and healthchecks-style pings.

Sending never raises. A broken alert channel is logged, and the problem is
returned so the caller can still exit with an error code.
"""

from __future__ import annotations

import logging
import socket
from dataclasses import asdict, dataclass, field

from ..config import AlertsConfig
from ..secrets import mask
from .email import send_email
from .ping import send_ping
from .slack import send_slack
from .webhook import send_webhook

log = logging.getLogger(__name__)


@dataclass
class Event:
    kind: str  # backup, verify, restore_test, prune, stale, cycle, summary, test
    ok: bool
    title: str
    details: list[str] = field(default_factory=list)
    label: str = ""
    host: str = field(default_factory=socket.gethostname)
    run_id: str | None = None

    @property
    def subject(self) -> str:
        state = "OK" if self.ok else "FAILED"
        prefix = f"[{self.label}] " if self.label else ""
        # One line, always: a line break would make the email library refuse the message.
        return " ".join(f"{prefix}pgbackup-guard {state}: {self.title}".split())

    def text(self) -> str:
        lines = [self.subject, ""]
        lines += [f"- {d}" for d in self.details] or ["(no details)"]
        lines += ["", f"host: {self.host}"]
        if self.run_id:
            lines.append(f"run: {self.run_id}")
        return "\n".join(lines)

    def as_dict(self) -> dict:
        data = asdict(self)
        data["subject"] = self.subject
        return data


def notify(cfg: AlertsConfig, event: Event, force: bool = False) -> list[str]:
    """Send an event to every configured channel. Returns channel errors."""
    if not event.label:
        event.label = cfg.label
    event.title = mask(event.title)
    event.details = [mask(d) for d in event.details]
    errors: list[str] = []
    loud = force or not event.ok or cfg.notify_on_success

    def attempt(name: str, func, *args) -> None:
        try:
            func(*args)
            log.info("alert sent via %s", name)
        except Exception as exc:
            log.error("alert via %s failed: %s", name, exc)
            errors.append(mask(f"{name}: {exc}"))

    if cfg.ping and event.kind in {"backup", "cycle", "test"}:
        attempt("ping", send_ping, cfg.ping, event)
    if loud:
        if cfg.email:
            attempt("email", send_email, cfg.email, event)
        if cfg.slack:
            attempt("slack", send_slack, cfg.slack, event)
        if cfg.webhook:
            attempt("webhook", send_webhook, cfg.webhook, event)
    return errors


def channels(cfg: AlertsConfig) -> list[str]:
    return [name for name in ("email", "slack", "webhook", "ping") if getattr(cfg, name)]
