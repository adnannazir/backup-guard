import json
import os
import re
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest import mock

import pytest
from click.testing import CliRunner

from backup_guard.cli import main, next_start
from backup_guard.config import Config, ConfigError, load_config
from backup_guard.lock import StorageLock
from backup_guard.manifest import save_state
from backup_guard.metrics import render_metrics, serve
from backup_guard.status import check_health

from .conftest import make_run

NOW = datetime(2026, 12, 15, 12, 0, tzinfo=timezone.utc)
LINE = re.compile(r'^backup_guard_\w+\{(\w+="(\\.|[^"\\])*",?)*\} -?[\d.e+-]+$')


def config(storage, **extra):
    return Config.model_validate({"backup": {"storage": str(storage)}, **extra})


def write(tmp_path, storage, more=""):
    path = tmp_path / "backup-guard.yml"
    path.write_text(f"backup: {{storage: {storage}, min_free_space_gb: 0}}\n{more}")
    return path


# --- metrics ------------------------------------------------------------------------------------


def test_metrics_are_well_formed(storage):
    make_run(storage, NOW - timedelta(hours=1), restore_ok=True)
    cfg = config(storage, alerts={"label": 'we"ird\\\nname'}, remote={"bucket": "b"})
    copy = {"run_id": "x", "backup_started_at": NOW.isoformat(), "size": 7}
    save_state(storage, cfg.source.key, "remote.logical", copy)
    text = render_metrics(cfg, check_health(cfg, now=NOW))
    lines = text.splitlines()
    for line in lines:
        assert line.startswith("# ") or LINE.match(line), line
    names = [line.split("{")[0] for line in lines if not line.startswith("#")]
    assert {"backup_guard_healthy", "backup_guard_last_good_timestamp_seconds"} <= set(names)
    assert "backup_guard_last_offsite_bytes" in names
    # each family is described once and stays together
    described = [line.split()[2] for line in lines if line.startswith("# TYPE")]
    assert len(described) == len(set(described))


def test_metrics_with_no_backups(storage):
    cfg = config(storage)
    text = render_metrics(cfg, check_health(cfg, now=NOW))
    assert re.search(r"^backup_guard_healthy\{.*\} 0$", text, re.M)
    assert "last_good" not in text


def test_http_server(storage):
    make_run(storage, datetime.now(timezone.utc) - timedelta(hours=1))
    server = serve(config(storage), "127.0.0.1:0")
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        with urllib.request.urlopen(f"{base}/metrics", timeout=5) as resp:
            assert resp.headers["Content-Type"].startswith("text/plain; version=0.0.4")
            assert b"backup_guard_healthy" in resp.read()
        with urllib.request.urlopen(f"{base}/healthz", timeout=5) as resp:
            assert resp.read() == b"ok\n"
        with pytest.raises(urllib.error.HTTPError) as err:
            urllib.request.urlopen(f"{base}/../../etc/passwd", timeout=5)
        assert err.value.code == 404
        for run in storage.glob("2*"):
            (run / "app.dump").unlink()
        with pytest.raises(urllib.error.HTTPError) as err:
            urllib.request.urlopen(f"{base}/healthz", timeout=5)
        assert err.value.code == 503 and b"app.dump" not in err.value.read()
    finally:
        server.shutdown()
        server.server_close()


# --- schedule -----------------------------------------------------------------------------------


def at(storage, time, zone="UTC"):
    return config(storage, schedule={"at": time, "timezone": zone})


def test_fixed_time_of_day(storage):
    cfg = at(storage, "02:15")
    assert next_start(cfg, None, NOW) == datetime(2026, 12, 16, 2, 15, tzinfo=timezone.utc)
    morning = datetime(2026, 12, 15, 2, 15, 3, tzinfo=timezone.utc)
    assert next_start(cfg, morning, morning) == datetime(2026, 12, 16, 2, 15, tzinfo=timezone.utc)
    # it was down during the night: the missed run is due at once
    assert next_start(cfg, morning - timedelta(days=1), NOW) < NOW


def test_time_zones_and_daylight_saving(storage):
    cfg = at(storage, "02:30", "Europe/Berlin")
    before = datetime(2027, 3, 27, 12, 0, tzinfo=timezone.utc)  # 02:30 does not exist next day
    first = next_start(cfg, before, before)
    assert first == datetime(2027, 3, 28, 1, 30, tzinfo=timezone.utc)
    second = next_start(cfg, first, first)
    assert second == datetime(2027, 3, 29, 0, 30, tzinfo=timezone.utc)
    autumn = datetime(2027, 10, 30, 12, 0, tzinfo=timezone.utc)  # 02:30 comes twice next day
    first = next_start(cfg, autumn, autumn)
    assert next_start(cfg, first, first) - first >= timedelta(hours=24)


def test_interval(storage):
    cfg = config(storage, schedule={"backup_every": "6h"})
    assert next_start(cfg, None, NOW) == NOW
    assert next_start(cfg, NOW, NOW) == NOW + timedelta(hours=6)


@pytest.mark.parametrize(
    ("section", "message"),
    [
        ("schedule: {at: '25:00'}", "schedule.at"),
        ("schedule: {at: '02:00', timezone: Mars/Base}", "time zone"),
        ("metrics: {listen: '9000'}", "metrics.listen"),
        ("logical: false", "nothing to back up"),
        ("physical: {max_rate: fast}", "physical.max_rate"),
    ],
)
def test_bad_settings_are_named(tmp_path, storage, section, message):
    with pytest.raises(ConfigError, match=message):
        load_config(write(tmp_path, storage, section))


@pytest.mark.parametrize(
    "args",
    [
        ["-Fp"],
        ["--format=plain"],
        ["--file=/tmp/x"],
        ["-s"],
        ["--schema-only"],
        ["--schema-o"],
        ["--enable-row-security"],
        ["--no-data"],
        ["-j4"],
        ["--host=other"],
    ],
)
def test_pg_dump_args_that_spoil_the_backup_are_refused(args):
    with pytest.raises(ValueError, match="not allowed"):
        Config.model_validate({"backup": {"storage": "/x", "pg_dump_args": args}})


def test_ordinary_pg_dump_args_are_fine():
    args = ["--schema=sales", "-T", "log", "--exclude-table-data=audit.*", "--no-comments", "-v"]
    Config.model_validate({"backup": {"storage": "/x", "pg_dump_args": args, "compress": "zstd:3"}})


# --- failures must be heard ---------------------------------------------------------------------


def run_cli(path, *args):
    return CliRunner().invoke(main, ["-c", str(path), *args])


WEBHOOK = "alerts: {webhook: {url: 'http://hooks.invalid/x'}}"


@pytest.mark.parametrize("command", ["run", "backup"])
def test_a_crash_sends_an_alert(tmp_path, storage, command):
    path = write(tmp_path, storage, WEBHOOK)
    full = OSError(28, "No space left on device")
    with (
        mock.patch("backup_guard.cycle.run_backup", side_effect=full),
        mock.patch("backup_guard.alerts.send_webhook") as send,
    ):
        result = run_cli(path, command)
    assert result.exit_code == 1
    event = send.call_args.args[1]
    assert not event.ok and "No space left" in event.text()


def test_run_alerts_when_another_run_holds_the_lock(tmp_path, storage):
    path = write(tmp_path, storage, WEBHOOK)
    with mock.patch("backup_guard.alerts.send_webhook") as send, StorageLock(storage):
        assert run_cli(path, "run").exit_code == 3
        assert "another run is active" in send.call_args.args[1].title
        assert run_cli(path, "verify").exit_code == 3


def test_an_alert_that_cannot_be_delivered_is_a_failure(tmp_path, storage):
    path = write(tmp_path, storage, "alerts: {webhook: {url: 'http://127.0.0.1:9/x'}}")
    result = run_cli(path, "check")
    assert result.exit_code == 1 and "alert not delivered" in result.output


def test_vanished_database_is_reported_once(storage):
    cfg = config(storage)
    now = datetime.now(timezone.utc)
    make_run(storage, now - timedelta(hours=3), databases=("app", "old"))
    make_run(storage, now - timedelta(hours=2))
    assert any("database old" in p for p in check_health(cfg).problems)
    make_run(storage, now - timedelta(hours=1))
    assert check_health(cfg).ok


def test_missing_files_unreadable_and_future_runs_are_problems(storage):
    cfg = config(storage)
    now = datetime.now(timezone.utc)
    broken = make_run(storage, now - timedelta(days=2))
    (broken.path / "manifest.json").unlink()
    emptied = make_run(storage, now - timedelta(days=1))
    (emptied.path / "app.dump").unlink()
    make_run(storage, now - timedelta(hours=1))
    make_run(storage, now + timedelta(days=30))
    text = "\n".join(check_health(cfg).problems)
    assert f"run {broken.run_id}: manifest.json is missing" in text
    assert f"run {emptied.run_id} failed verification: app.dump: No such file" in text
    assert "dated in the future" in text


def test_interrupted_run_is_reported_until_a_newer_one_works(storage):
    cfg = config(storage)
    now = datetime.now(timezone.utc)
    make_run(storage, now - timedelta(hours=5))
    partial = (now - timedelta(hours=1)).strftime("%Y-%m-%dT%H%M%SZ.partial")
    (storage / partial).mkdir()
    assert any("interrupted" in p for p in check_health(cfg).problems)
    with StorageLock(storage):  # it may simply still be working
        assert check_health(cfg).ok
    make_run(storage, now)
    assert check_health(cfg).ok


def test_unmounted_storage_is_refused(tmp_path, storage):
    more = f"\nsource: {{host: 127.0.0.1, port: 9}}\n{WEBHOOK}"
    path = tmp_path / "backup-guard.yml"
    path.write_text(f"backup: {{storage: {storage}, require_mount: {storage}}}{more}")
    with mock.patch("backup_guard.alerts.send_webhook") as send:
        assert run_cli(path, "backup").exit_code == 1
    assert "is not mounted" in send.call_args.args[1].details[0]


def test_delete_command(tmp_path, storage):
    now = datetime.now(timezone.utc)
    old, new = make_run(storage, now - timedelta(days=1)), make_run(storage, now)
    path = write(tmp_path, storage)
    assert "newest good" in run_cli(path, "delete", new.run_id, "--yes").output
    assert run_cli(path, "delete", old.run_id).exit_code == 1  # no answer to the question
    assert old.path.exists()
    assert run_cli(path, "delete", old.run_id, "--yes").exit_code == 0
    assert not old.path.exists() and new.path.exists()


def test_status_of_a_shared_folder_shows_only_this_server(storage):
    now = datetime.now(timezone.utc)
    make_run(storage, now, source="u@other:5432/postgres")
    health = check_health(config(storage))
    assert health.problems == ["no good backup exists"]


def test_scheduler_survives_a_broken_health_check(tmp_path, storage):
    from backup_guard import cli

    cfg = config(storage, schedule={"backup_every": "1s"}, alerts={"webhook": {"url": "http://x"}})
    calls = SimpleNamespace(cycles=0)

    def cycle(_cfg):
        calls.cycles += 1
        if calls.cycles == 3:
            import os
            import signal

            os.kill(os.getpid(), signal.SIGTERM)
        raise RuntimeError("boom")

    path = tmp_path / "c.yml"
    path.write_text(json.dumps(cfg.model_dump(mode="json", exclude_none=True)))
    with (
        mock.patch.object(cli, "do_cycle", cycle),
        mock.patch("backup_guard.alerts.send_webhook") as s,
    ):
        result = run_cli(path, "schedule", "--now")
    assert result.exit_code == 0, result.exception
    crashes = [c.args[1] for c in s.call_args_list if c.args[1].kind == "cycle"]
    assert calls.cycles == 3 and len(crashes) == 3
    assert "boom" in crashes[0].details[0]


def test_prune_looks_at_the_files_and_not_only_at_the_manifest(tmp_path, storage):
    now = datetime.now(timezone.utc)
    old = make_run(storage, now - timedelta(days=1))
    new = make_run(storage, now)
    (new.path / "app.dump").unlink()
    retention = "retention: {daily: 1, weekly: 0, monthly: 0}"
    result = run_cli(write(tmp_path, storage, retention), "prune")
    assert "pruning paused" in result.output and old.path.exists()


def test_everything_written_is_private_from_the_start(tmp_path, storage):
    before = os.umask(0o022)
    try:
        run_cli(write(tmp_path, storage), "status")
        assert os.umask(0o022) == 0o077
    finally:
        os.umask(before)
