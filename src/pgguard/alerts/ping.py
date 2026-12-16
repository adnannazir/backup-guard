"""healthchecks.io-style ping: GET the URL on success, POST to URL/fail on failure.

Works with healthchecks.io, its self-hosted version, Uptime Kuma push monitors
(success only) and anything else that watches for a regular request.
"""

from __future__ import annotations

import urllib.request

from .http import TIMEOUT, post


def send_ping(cfg, event) -> None:
    if event.ok:
        req = urllib.request.Request(cfg.url, headers={"User-Agent": "pgbackup-guard"})
        with urllib.request.urlopen(req, timeout=TIMEOUT):  # noqa: S310
            return
    post(cfg.url.rstrip("/") + "/fail", event.text().encode(), "text/plain")
