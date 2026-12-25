from __future__ import annotations

import os

from .http import post_json


def _escape(text: str) -> str:
    """Slack's rules. Without this, a name like <!channel> would notify everyone."""
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def send_slack(cfg, event) -> None:
    url = cfg.webhook_url or os.environ.get(cfg.webhook_env or "", "")
    if not url:
        raise RuntimeError(f"Slack webhook variable {cfg.webhook_env} is not set")
    icon = ":white_check_mark:" if event.ok else ":rotating_light:"
    body = "\n".join(f"• {_escape(d)}" for d in event.details[:15])
    footer = f"_host {event.host}" + (f", run {event.run_id}_" if event.run_id else "_")
    post_json(url, {"text": f"{icon} *{_escape(event.subject)}*\n{body}\n{footer}"})
