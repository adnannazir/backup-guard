from __future__ import annotations

import json
import urllib.request

TIMEOUT = 15


def post(url: str, body: bytes, content_type: str, headers: dict[str, str] | None = None) -> int:
    req = urllib.request.Request(url, data=body, method="POST")
    req.add_header("Content-Type", content_type)
    req.add_header("User-Agent", "pgbackup-guard")
    for key, value in (headers or {}).items():
        req.add_header(key, value)
    with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:  # noqa: S310 - URL comes from config
        return resp.status


def post_json(url: str, payload: dict, headers: dict[str, str] | None = None) -> int:
    return post(url, json.dumps(payload).encode(), "application/json", headers)
