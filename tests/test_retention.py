import random
from datetime import datetime, timedelta, timezone

from backup_guard.config import RetentionConfig
from backup_guard.manifest import is_good, list_runs
from backup_guard.retention import apply_prune, empty_trash, plan_prune

from .conftest import make_run

NOW = datetime(2026, 12, 15, 2, 0, tzinfo=timezone.utc)


def daily_runs(storage, days, **kwargs):
    return [make_run(storage, NOW - timedelta(days=d), **kwargs) for d in range(days)]


def ids(plan):
    return sorted(r.run_id for r, _ in plan.delete)


def test_keeps_last_n_daily(storage):
    daily_runs(storage, 10)
    plan = plan_prune(list_runs(storage), RetentionConfig(daily=7, weekly=0, monthly=0), NOW)
    assert len(plan.delete) == 3
    kept = set(plan.keep)
    newest = sorted(r.run_id for r in list_runs(storage))[-7:]
    assert kept == set(newest)


def test_gfs_keeps_weekly_and_monthly(storage):
    daily_runs(storage, 120)
    policy = RetentionConfig(daily=7, weekly=4, monthly=3)
    plan = plan_prune(list_runs(storage), policy, NOW)
    kept = list_runs(storage)
    kept_ids = set(plan.keep)
    assert len(kept_ids) <= 7 + 4 + 3
    assert all(plan.kept_because(i) for i in kept_ids)
    monthly = sorted(i for i in kept_ids if "monthly" in plan.kept_because(i))
    # newest backup in each of the last 3 months that have backups
    assert monthly == ["2026-10-31T020000Z", "2026-11-30T020000Z", "2026-12-15T020000Z"]
    assert len([i for i in kept_ids if "weekly" in plan.kept_because(i)]) == 4
    assert len(plan.delete) == len(kept) - len(kept_ids)


def test_several_runs_a_day_keep_the_newest_each_day(storage):
    for hour in (1, 7, 13, 19):
        make_run(storage, NOW.replace(hour=hour) - timedelta(days=1))
    make_run(storage, NOW)
    plan = plan_prune(list_runs(storage), RetentionConfig(daily=2, weekly=0, monthly=0), NOW)
    assert sorted(plan.keep) == ["2026-12-14T190000Z", "2026-12-15T020000Z"]


def test_newest_failed_pauses_everything(storage):
    daily_runs(storage, 10)
    make_run(storage, NOW + timedelta(minutes=5), status="failed", verify_ok=None)
    plan = plan_prune(list_runs(storage), RetentionConfig(daily=1, weekly=0, monthly=0), NOW)
    assert plan.paused and "not good" in plan.paused
    assert plan.delete == []


def test_newest_failing_verification_pauses_too(storage):
    daily_runs(storage, 5)
    make_run(storage, NOW + timedelta(minutes=5), verify_ok=False)
    plan = plan_prune(list_runs(storage), RetentionConfig(daily=1, weekly=0, monthly=0), NOW)
    assert plan.paused
    assert plan.delete == []


def test_no_good_backup_deletes_nothing(storage):
    for d in range(3):
        make_run(storage, NOW - timedelta(days=d), status="failed", verify_ok=None)
    plan = plan_prune(list_runs(storage), RetentionConfig(daily=1), NOW)
    assert plan.paused == "no good backup exists yet; nothing deleted"
    assert plan.delete == []


def test_old_failed_runs_are_removed(storage):
    make_run(storage, NOW - timedelta(days=2), status="failed", verify_ok=None)
    make_run(storage, NOW - timedelta(days=1))
    make_run(storage, NOW)
    plan = plan_prune(list_runs(storage), RetentionConfig(daily=7, weekly=0, monthly=0), NOW)
    assert ids(plan) == ["2026-12-13T020000Z"]


def test_keep_last_wins_over_zero_buckets(storage):
    daily_runs(storage, 5)
    plan = plan_prune(
        list_runs(storage), RetentionConfig(daily=0, weekly=0, monthly=0, keep_last=2), NOW
    )
    assert len(plan.keep) == 2
    assert len(plan.delete) == 3


def test_stopped_job_does_not_expire_old_backups(storage):
    # Backups stopped 40 days ago. Daily=7 counts days *with* backups, so 7 stay.
    for d in range(40, 50):
        make_run(storage, NOW - timedelta(days=d))
    plan = plan_prune(list_runs(storage), RetentionConfig(daily=7, weekly=0, monthly=0), NOW)
    assert len(plan.keep) == 7


def test_stale_partial_is_removed_fresh_one_kept(storage):
    make_run(storage, NOW - timedelta(days=1))
    (storage / "2026-12-10T020000Z.partial").mkdir()
    (storage / "2026-12-15T013000Z.partial").mkdir()
    (storage / "not-a-backup").mkdir()
    runs = list_runs(storage, include_partial=True)
    plan = plan_prune(runs, RetentionConfig(), NOW)
    assert ids(plan) == ["2026-12-10T020000Z"]
    apply_prune(plan)
    assert not (storage / "2026-12-10T020000Z.partial").exists()
    assert (storage / "2026-12-15T013000Z.partial").exists()
    assert (storage / "not-a-backup").exists()


def test_dry_run_deletes_nothing(storage):
    daily_runs(storage, 5)
    plan = plan_prune(list_runs(storage), RetentionConfig(daily=1, weekly=0, monthly=0), NOW)
    deleted, errors = apply_prune(plan, dry_run=True)
    assert not errors
    assert len(deleted) == 4
    assert len(list_runs(storage)) == 5


# --- what 0.1 got wrong, or did not think of -------------------------------------------------

ONE_DAILY = RetentionConfig(daily=1, weekly=0, monthly=0)
SEVEN_DAILY = RetentionConfig(daily=7, weekly=0, monthly=0)


def test_a_damaged_manifest_never_gets_a_run_deleted(storage):
    old = make_run(storage, NOW - timedelta(days=3))
    (old.path / "manifest.json").write_text("{broken")
    daily_runs(storage, 3)
    plan = plan_prune(list_runs(storage), ONE_DAILY, NOW)
    assert old.run_id not in ids(plan)
    assert "manifest" in plan.kept_because(old.run_id)[0]


def test_one_bad_read_does_not_wipe_the_history(storage):
    # A flaky disk made `verify --all` fail for everything but tonight's backup.
    for d in range(1, 6):
        make_run(storage, NOW - timedelta(days=d), verify_ok=False)
    make_run(storage, NOW)
    plan = plan_prune(list_runs(storage), SEVEN_DAILY, NOW)
    assert plan.delete == []


def test_a_damaged_run_does_not_take_a_good_runs_place(storage):
    good = make_run(storage, NOW - timedelta(days=1, hours=5))
    make_run(storage, NOW - timedelta(days=1), verify_ok=False)  # newer, same day
    make_run(storage, NOW)
    plan = plan_prune(list_runs(storage), RetentionConfig(daily=2, weekly=0, monthly=0), NOW)
    assert good.run_id in plan.keep


def test_damaged_runs_leave_when_their_time_is_up(storage):
    old = make_run(storage, NOW - timedelta(days=30), verify_ok=False)
    daily_runs(storage, 8)
    plan = plan_prune(list_runs(storage), SEVEN_DAILY, NOW)
    assert old.run_id in ids(plan)


def test_failed_restore_test_pauses(storage):
    daily_runs(storage, 5)
    make_run(storage, NOW + timedelta(minutes=5), restore_ok=False)
    plan = plan_prune(list_runs(storage), ONE_DAILY, NOW)
    assert "restore test" in plan.paused
    assert plan.delete == []


def test_newest_proven_backup_stays(storage):
    proven = make_run(storage, NOW - timedelta(days=20), restore_ok=True)
    daily_runs(storage, 10)
    plan = plan_prune(list_runs(storage), ONE_DAILY, NOW)
    assert "newest restore-tested" in plan.kept_because(proven.run_id)


def test_a_wrong_clock_pauses(storage):
    daily_runs(storage, 5)
    make_run(storage, NOW + timedelta(days=400))
    plan = plan_prune(list_runs(storage), ONE_DAILY, NOW)
    assert "future" in plan.paused
    assert plan.delete == []


def test_two_servers_in_one_folder_do_not_eat_each_others_backups(storage):
    for d in range(3):
        make_run(storage, NOW - timedelta(days=d), source="u@db1:5432/postgres")
        make_run(storage, NOW - timedelta(days=d, hours=1), source="u@db2:5432/postgres")
    plan = plan_prune(list_runs(storage), RetentionConfig(daily=3, weekly=0, monthly=0), NOW)
    assert plan.delete == []


def test_a_failing_server_pauses_only_its_own_backups(storage):
    for d in range(1, 4):
        make_run(storage, NOW - timedelta(days=d), source="u@db1:5432/postgres")
        make_run(storage, NOW - timedelta(days=d, hours=1), source="u@db2:5432/postgres")
    make_run(storage, NOW, status="failed", verify_ok=None, source="u@db1:5432/postgres")
    plan = plan_prune(list_runs(storage), ONE_DAILY, NOW)
    assert {r.source_key for r, _ in plan.delete} == {"db2:5432"}


def test_logical_and_physical_have_their_own_rules(storage):
    for d in range(4):
        make_run(storage, NOW - timedelta(days=d))
        make_run(storage, NOW - timedelta(days=d, hours=1), kind="physical")
    policies = {"logical": SEVEN_DAILY, "physical": ONE_DAILY}
    plan = plan_prune(list_runs(storage), policies.__getitem__, NOW)
    assert [r.type for r, _ in plan.delete] == ["physical"] * 3


def test_an_interrupted_deletion_never_looks_like_a_backup(storage, monkeypatch):
    daily_runs(storage, 3)
    plan = plan_prune(list_runs(storage), ONE_DAILY, NOW)

    def killed(path):
        (path / "app.dump").unlink()
        raise OSError("killed halfway")

    monkeypatch.setattr("backup_guard.retention.shutil.rmtree", killed)
    deleted, errors = apply_prune(plan)
    assert deleted == [] and len(errors) == 2
    monkeypatch.undo()
    assert len(list_runs(storage)) == 1
    empty_trash(storage)
    assert [p.name for p in storage.iterdir()] == ["2026-12-15T020000Z"]


def test_linked_run_folders_are_left_alone(storage, tmp_path):
    daily_runs(storage, 2)
    moved = make_run(tmp_path / "elsewhere", NOW - timedelta(days=9))
    (storage / moved.run_id).symlink_to(moved.path)
    deleted, errors = apply_prune(plan_prune(list_runs(storage), ONE_DAILY, NOW))
    assert len(deleted) == 1 and "is a link" in errors[0]
    assert (moved.path / "app.dump").exists()


def test_random_histories_never_lose_the_last_good_backup(storage, tmp_path):
    rng = random.Random(20261215)
    for round_number in range(150):
        folder = tmp_path / str(round_number)
        folder.mkdir()
        for d in sorted(rng.sample(range(200), rng.randint(1, 25)), reverse=True):
            status = rng.choice(["ok"] * 5 + ["failed"])
            make_run(
                folder,
                NOW - timedelta(days=d),
                status=status,
                verify_ok=rng.choice([True] * 5 + [False]) if status == "ok" else None,
                restore_ok=rng.choice([None, None, True, False]) if status == "ok" else None,
            )
        policy = RetentionConfig(
            daily=rng.randint(0, 5), weekly=rng.randint(0, 3), monthly=rng.randint(0, 3)
        )
        runs = list_runs(folder)
        plan = plan_prune(runs, policy, NOW)
        gone = {r.run_id for r, _ in plan.delete}
        left = [r for r in runs if r.run_id not in gone]
        assert gone.isdisjoint(plan.keep) and gone | set(plan.keep) == {r.run_id for r in runs}
        for wanted in (is_good, lambda r: is_good(r) and r.restore_test and r.restore_test["ok"]):
            matching = [r for r in runs if wanted(r)]
            if matching:
                assert any(wanted(r) for r in left), (round_number, plan.paused)
        if not is_good(runs[-1]):
            assert not gone
        # doing it again changes nothing
        assert plan_prune(left, policy, NOW).delete == []
