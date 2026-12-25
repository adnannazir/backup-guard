import json

import pytest

from backup_guard.backup import dump_filenames
from backup_guard.config import SourceConfig
from backup_guard.lock import LockBusy, StorageLock
from backup_guard.manifest import Run, find_run, list_runs, sha256_file
from backup_guard.pgtools import archive_table_names, source_endpoint
from backup_guard.postgres import _only_harmless
from backup_guard.restore_test import scratch_name
from backup_guard.secrets import mask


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
    assert all(r.status == "unreadable" for r in runs)
    assert len(list_runs(storage, include_partial=True)) == 3
    assert find_run(runs, None) is None


def test_run_save_roundtrip(storage):
    path = storage / "2026-12-01T000000Z"
    path.mkdir()
    run = Run(
        path=path,
        data={"status": "ok", "files": [{"name": "a", "size": 5}, {"name": "b", "size": 7}]},
    )
    run.save()
    again = Run.load(path)
    assert again.ok and again.size_bytes == 12
    assert json.loads((path / "manifest.json").read_text())["status"] == "ok"


def test_scratch_name_is_safe_and_short():
    name = scratch_name("My-Very Long Database Name With Ünicode And More", "2026-12-15T020000Z")
    assert name.startswith("backup_guard_rt_my_very_long_database_na_")
    assert name.endswith("20261215020000")
    assert len(name) <= 63
    assert all(c.isalnum() or c == "_" for c in name)


def test_scratch_names_of_similar_databases_differ():
    run_id = "2026-12-15T020000Z"
    assert scratch_name("a-b", run_id) != scratch_name("a_b", run_id)


@pytest.mark.parametrize("name", ["../x", "/etc/passwd", "..", "a/b", "", "a\\b", None, 5])
def test_unsafe_names_in_a_manifest_make_it_unreadable(storage, name):
    path = storage / "2026-12-01T000000Z"
    path.mkdir()
    (path / "manifest.json").write_text(json.dumps({"status": "ok", "files": [{"name": name}]}))
    assert Run.load(path).status == "unreadable"


def test_file_names_never_collide():
    names = dump_filenames(["a/b", "a_b", "A_B", "a b", "shop"])
    assert len({n.lower() for n in names.values()}) == 5
    assert names["shop"] == "shop.dump"
    assert not any("/" in n for n in names.values())


def test_table_names_are_found_in_a_dump_listing():
    toc = (
        "; Archive created at ...\n"
        "3456; 0 16385 TABLE DATA public orders postgres\n"
        "3457; 0 16390 TABLE DATA sales Order Lines some owner\n"
        "3458; 0 16391 TABLE public orders postgres\n"
    )
    found = archive_table_names(toc)
    assert {"public orders", "sales Order Lines"} <= found
    assert "public order" not in found


def test_only_the_known_harmless_restore_error_is_ignored():
    harmless = (
        "pg_restore: error: could not execute query: ERROR:  "
        'unrecognized configuration parameter "transaction_timeout"\n'
        "Command was: SET transaction_timeout = 0;\n"
    )
    real = "pg_restore: error: could not execute query: ERROR:  out of memory\n"
    total = "pg_restore: warning: errors ignored on restore: {}"
    assert _only_harmless(harmless + total.format(1))
    assert _only_harmless(harmless * 5 + total.format(2))  # parallel workers
    assert not _only_harmless(harmless + real + total.format(2))
    assert not _only_harmless(harmless + total.format(2))
    assert not _only_harmless("pg_restore: error: connection lost")
    assert not _only_harmless("")


@pytest.mark.parametrize("host", ["db.example", "/var/run/postgresql", "::1"])
def test_a_run_knows_its_server(tmp_path, host):
    source = SourceConfig(host=host)
    described = source_endpoint(source).describe()
    assert Run(path=tmp_path, data={"source": described}).source_key == source.key
