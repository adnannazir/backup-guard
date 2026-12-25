import json

import pytest

from pgguard.lock import LockBusy, StorageLock
from pgguard.manifest import Run, find_run, list_runs, sha256_file
from pgguard.restore_test import scratch_name
from pgguard.secrets import mask


def test_mask_hides_passwords():
    assert mask("host=db password=s3cret user=x") == "host=db password=*** user=x"
    assert mask("password='a b' host=db") == "password=*** host=db"
    assert mask("postgresql://app:s3cret@db:5432/shop") == "postgresql://app:***@db:5432/shop"


def test_lock_is_exclusive(tmp_path):
    with StorageLock(tmp_path):
        with pytest.raises(LockBusy):
            with StorageLock(tmp_path):
                pass
    with StorageLock(tmp_path):
        pass


def test_sha256(tmp_path):
    path = tmp_path / "f"
    path.write_bytes(b"abc")
    assert sha256_file(path).startswith("ba7816bf")


def test_list_runs_ignores_strangers_and_handles_broken_manifests(storage):
    (storage / "2026-12-01T000000Z").mkdir()
    (storage / "2026-12-02T000000Z").mkdir()
    (storage / "2026-12-02T000000Z" / "manifest.json").write_text("{not json")
    (storage / "lost+found").mkdir()
    (storage / "2026-12-03T000000Z.partial").mkdir()
    runs = list_runs(storage)
    assert [r.run_id for r in runs] == ["2026-12-01T000000Z", "2026-12-02T000000Z"]
    assert all(r.status == "failed" for r in runs)
    assert len(list_runs(storage, include_partial=True)) == 3
    assert find_run(storage, None) is None


def test_run_save_roundtrip(storage):
    path = storage / "2026-12-01T000000Z"
    path.mkdir()
    run = Run(path=path, data={"status": "ok", "files": [{"size": 5}, {"size": 7}]})
    run.save()
    again = Run.load(path)
    assert again.ok and again.size_bytes == 12
    assert json.loads((path / "manifest.json").read_text())["status"] == "ok"


def test_scratch_name_is_safe_and_short():
    name = scratch_name("My-Very Long Database Name With Ünicode And More", "2026-12-15T020000Z")
    assert name.startswith("pgguard_rt_my_very_long_database_name_")
    assert name.endswith("20261215020000")
    assert len(name) <= 63
    assert all(c.isalnum() or c == "_" for c in name)
