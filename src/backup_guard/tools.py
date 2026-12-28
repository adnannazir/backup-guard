"""Running the client programs of a database server."""

from __future__ import annotations

import logging
import os
import shutil
import subprocess
from collections.abc import Sequence
from pathlib import Path
from typing import Protocol

from .secrets import mask, register

log = logging.getLogger(__name__)


class Target(Protocol):
    """Where a program connects to. It gets its password through the environment or a file."""

    def env(self) -> dict[str, str]: ...


class ToolError(Exception):
    """A client tool exited with an error. `stderr` holds everything it printed."""

    def __init__(self, message: str, stderr: str = "") -> None:
        super().__init__(message)
        self.stderr = stderr


def password_from(env_name: str | None, required: bool = True) -> str | None:
    """The password in an environment variable, from now on hidden in all output."""
    if not env_name:
        return None
    value = os.environ.get(env_name)
    if value is None and required:
        raise ToolError(f"password variable {env_name} is not set")
    register(value)
    return value


def find_tool(name: str) -> str:
    path = shutil.which(name)
    if not path:
        raise ToolError(f"{name} not found on PATH; install the client programs of the database")
    return path


def part_of(extra: str) -> str:
    """How to get a package that only some databases or settings need."""
    return (
        f"It comes with backup-guard[{extra}] and with backup-guard[all]: "
        "https://github.com/adnannazir/backup-guard#install"
    )


def is_program(path: Path) -> bool:
    try:
        return path.is_file() and os.access(path, os.X_OK)
    except OSError:  # a folder on the PATH that this user may not look into
        return False


def run_tool(
    args: Sequence[str],
    endpoint: Target,
    stdout=None,
    timeout: float | None = None,
    expected: str | None = None,
    stdin=None,
) -> str:
    """Run a client tool. Returns stdout text when not redirected.

    A warning with the `expected` words in it is not passed on.
    """
    tool = find_tool(args[0])
    name = os.path.basename(args[0])
    cmd = [tool, *args[1:]]
    log.debug("running %s", mask(" ".join(cmd)))
    try:
        proc = subprocess.run(
            cmd,
            env=endpoint.env(),
            stdin=stdin if stdin is not None else subprocess.DEVNULL,
            stdout=stdout if stdout is not None else subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired:
        raise ToolError(f"{name} was stopped after {timeout:g} seconds (timeout)") from None
    err = mask(proc.stderr.decode(errors="replace").strip()) if proc.stderr else ""
    if proc.returncode != 0:
        raise ToolError(f"{name} failed (exit {proc.returncode}): {err[-2000:]}", err)
    if expected:
        err = "\n".join(line for line in err.splitlines() if expected not in line)
    if err:  # it worked, but had something to say, for example about circular foreign keys
        log.warning("%s: %s", name, err[-2000:])
    if stdout is None and proc.stdout is not None:
        return proc.stdout.decode(errors="replace")
    return ""
