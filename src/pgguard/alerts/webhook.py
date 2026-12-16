from __future__ import annotations

from .http import post_json


def send_webhook(cfg, event) -> None:
    post_json(cfg.url, event.as_dict(), cfg.headers)
