"""Keep passwords, keys and secret URLs out of logs, alerts, manifests and child processes."""

from __future__ import annotations

import logging
import os
import re

_PASSWORD_IN_CONNINFO = re.compile(
    r"((?:ssl)?password\s*=\s*)('(?:[^'\\]|\\.)*'|[^\s'&]+)", re.IGNORECASE
)
# Greedy up to the last @ before a slash or space, so a password holding an @ is hidden whole.
_PASSWORD_IN_URL = re.compile(r"(\b[a-z][a-z0-9+.-]*://[^:/@\s]*:)([^/\s]+)(@)", re.IGNORECASE)

# Shorter values would hide ordinary words, and hiding them would not protect much.
_MIN_LENGTH = 6
_TOO_COMMON = {"postgres", "password"}

_values: set[str] = set()
_env_names: set[str] = set()


def register(value: str | None) -> None:
    """Hide this exact value wherever mask() is applied."""
    if value and len(value) >= _MIN_LENGTH and value.lower() not in _TOO_COMMON:
        _values.add(value)


def register_env(name: str | None) -> None:
    """Hide the value of an environment variable and don't hand it to child processes."""
    if name:
        _env_names.add(name)
        register(os.environ.get(name))


def reset() -> None:
    """Forget everything (used by tests)."""
    _values.clear()
    _env_names.clear()


def mask(text: str) -> str:
    text = _PASSWORD_IN_CONNINFO.sub(r"\1***", text)
    text = _PASSWORD_IN_URL.sub(r"\1***\3", text)
    for value in sorted(_values, key=len, reverse=True):
        text = text.replace(value, "***")
    return text


def child_env() -> dict[str, str]:
    """The environment for child processes, without the secrets that belong to other parts."""
    return {k: v for k, v in os.environ.items() if k not in _env_names}


class MaskFilter(logging.Filter):
    """Masks secrets in every log record, tracebacks included."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.msg = mask(record.getMessage())
        record.args = None
        if record.exc_info:
            record.exc_text = mask(logging.Formatter().formatException(record.exc_info))
        return True
