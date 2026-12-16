from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from pgguard.manifest import RUN_ID_FORMAT, Run


def make_run(
    storage: Path, when: datetime, status: str = "ok", verify_ok: bool | None = True
) -> Run:
    """Write a fake run folder with a manifest, for tests that don't need PostgreSQL."""
    run_id = when.astimezone(timezone.utc).strftime(RUN_ID_FORMAT)
    path = storage / run_id
    path.mkdir(parents=True)
    data = {
        "run_id": run_id,
        "started_at": when.isoformat(),
        "finished_at": when.isoformat(),
        "status": status,
        "databases": ["app"],
        "files": [
            {"name": "app.dump", "kind": "dump", "database": "app", "size": 10, "sha256": "x"}
        ],
        "errors": [] if status == "ok" else ["app: boom"],
    }
    if verify_ok is not None:
        data["verify"] = {"ok": verify_ok, "problems": [] if verify_ok else ["checksum"]}
    (path / "manifest.json").write_text(json.dumps(data))
    return Run.load(path)


@pytest.fixture
def storage(tmp_path: Path) -> Path:
    path = tmp_path / "backups"
    path.mkdir()
    return path
