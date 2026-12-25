"""The WAL archive without a server: names, holes, what may be deleted, and the settings."""

from __future__ import annotations

import gzip
import struct
import subprocess
from datetime import datetime, timedelta, timezone

import pytest

from backup_guard.moment import Snapshot, stop_before
from backup_guard.recovery import (
    Goal,
    choose_run,
    config_lines,
    fetch_command,
    parse_moment,
    tablespace_problem,
)
from backup_guard.wal import (
    INCOMING,
    Archive,
    WalError,
    archive_folder,
    check_archive,
    check_segment,
    format_lsn,
    parse_lsn,
    prune_archive,
    read_partial,
    seal,
    segment_name,
)

from .conftest import make_run

SIZE = 2**20
SYSTEM = "7360000000000000000"
NOW = datetime(2026, 12, 20, 2, tzinfo=timezone.utc)


def content(number, timeline=1, system=SYSTEM, size=SIZE) -> bytes:
    head = struct.pack(
        "=HHIQI4xQII", 0xD118, 2, timeline, number * size, 0, int(system), size, 8192
    )
    return head.ljust(size, b"\1")


def put(folder, number, timeline=1, **what):
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{segment_name(timeline, number, SIZE)}.gz"
    path.write_bytes(gzip.compress(content(number, timeline, **what), 1))
    return path


@pytest.fixture
def folder(tmp_path):
    return archive_folder(tmp_path, SYSTEM)


def physical(storage, when, start, end, **options):
    run = make_run(storage, when, kind="physical", **options)
    run.data["wal"] = {
        "system_identifier": SYSTEM,
        "timeline": 1,
        "start_lsn": format_lsn(start * SIZE),
        "end_lsn": format_lsn(end * SIZE + 5),
    }
    run.save()
    return run


def test_positions_and_names():
    assert parse_lsn("1/6F2A0C8") == 0x1_06F2A0C8
    assert format_lsn(0x1_06F2A0C8) == "1/6F2A0C8"
    assert segment_name(3, 0x1FF, 2**24) == "0000000300000001000000FF"
    assert segment_name(1, 4096, 2**20) == "000000010000000100000000"
    for wrong in ("", "12", "1/2/3", "1/123456789", "x/1"):
        with pytest.raises(ValueError, match="not a WAL position"):
            parse_lsn(wrong)


def test_a_segment_has_to_be_what_its_name_says(folder):
    assert check_segment(put(folder, 7), SYSTEM) == SIZE
    for path, message in (
        (put(folder, 8, system="1"), "another cluster"),
        (put(folder, 9).rename(folder / f"{segment_name(1, 10, SIZE)}.gz"), "another part"),
    ):
        with pytest.raises(WalError, match=message):
            check_segment(path, SYSTEM)
    path = put(folder, 11)
    path.write_bytes(path.read_bytes()[:-20])
    with pytest.raises(WalError, match="damaged"):
        check_segment(path, SYSTEM)
    path.write_bytes(gzip.compress(content(11)[:-1]))
    with pytest.raises(WalError, match=f"holds {SIZE - 1} bytes"):
        check_segment(path, SYSTEM)
    path.write_bytes(gzip.compress(b"\0" * SIZE))
    with pytest.raises(WalError, match="does not start like"):
        check_segment(path, SYSTEM)


def test_new_files_are_checked_and_the_newest_stays(folder):
    incoming = folder / INCOMING
    for number in (1, 2, 3):
        put(incoming, number)
    broken = put(incoming, 0)
    broken.write_bytes(b"\x1f\x8bnonsense")
    done, problems = seal(folder)
    assert [p.name[-5:] for p in done] == ["01.gz", "02.gz"]
    assert len(problems) == 1 and (folder / f"{broken.name}.damaged").exists()
    assert [p.name[-5:] for p in incoming.iterdir()] == ["03.gz"]
    assert len(Archive(folder).files) == 3


def test_a_file_cut_off_anywhere_can_be_read_up_to_there(folder):
    path = put(folder, 4)
    whole = path.read_bytes()
    for length in (0, 1, 15, len(whole) // 2, len(whole)):
        path.write_bytes(whole[:length])
        assert content(4).startswith(read_partial(path))
    assert read_partial(path) == content(4)


def test_holes_and_timelines(folder):
    for number in (5, 6, 7, 9):
        put(folder, number)
    chain = Archive(folder).chain(1, 5 * SIZE + 100)
    assert len(chain) == 3 and chain.missing == segment_name(1, 8, SIZE)
    put(folder, 8)
    assert Archive(folder).chain(1, 5 * SIZE).missing is None
    # A new timeline began in segment 7: it has its own copy of that one.
    put(folder, 7, timeline=2)
    put(folder, 8, timeline=2)
    (folder / "00000002.history").write_text(f"1\t{format_lsn(7 * SIZE + 50)}\tno reason\n")
    archive = Archive(folder)
    chain = archive.chain(1, 5 * SIZE)
    assert [name[:8] for name, _ in chain.files] == ["00000001"] * 2 + ["00000002"] * 2
    assert len(archive.chain(1, 5 * SIZE, follow=1).files) == 5
    # A backup from after the fork cannot follow it.
    assert archive.chain(1, 8 * SIZE).timeline == 1
    with pytest.raises(WalError, match="began before the end"):
        archive.chain(1, 8 * SIZE, follow=2)
    with pytest.raises(WalError, match="does not come from"):
        archive.chain(1, 5 * SIZE, follow=9)


def test_wal_is_kept_from_the_oldest_backup_on(tmp_path, folder):
    for number in range(10):
        put(folder, number)
    assert prune_archive(folder, [])[1] == "no physical backup of this cluster yet; no WAL deleted"
    old = physical(tmp_path, NOW, 3, 4, verify_ok=False)  # damaged, and still a way back
    new = physical(tmp_path, NOW + timedelta(days=1), 7, 7)
    assert prune_archive(folder, [old, new], dry_run=True)[0] == 3
    assert len(Archive(folder).files) == 10
    assert prune_archive(folder, [old, new])[0] == 3
    assert min(Archive(folder).files)[2] == 3
    unknown = make_run(tmp_path, NOW + timedelta(days=2), kind="physical")
    count, reason, _ = prune_archive(folder, [new, unknown])
    assert count == 0 and "does not say which WAL it needs" in reason
    assert prune_archive(folder, [new])[0] == 4


def test_damage_found_later_counts_as_a_hole(folder):
    for number in (1, 2, 3):
        put(folder, number)
    path = folder / f"{segment_name(1, 2, SIZE)}.gz"
    path.write_bytes(path.read_bytes()[:50])
    assert len(check_archive(folder)) == 1
    assert Archive(folder).chain(1, SIZE).missing == segment_name(1, 2, SIZE)
    assert check_archive(folder) == []


def test_which_backup_to_start_from(tmp_path):
    runs = [physical(tmp_path, NOW + timedelta(days=d), d, d) for d in (1, 2, 3)]
    assert choose_run(runs, Goal()) is runs[2]
    assert choose_run(runs, Goal(time=NOW + timedelta(days=2, hours=5))) is runs[1]
    assert choose_run(runs, Goal(lsn=2 * SIZE + 5)) is runs[1]
    assert choose_run(runs, Goal(lsn=2 * SIZE + 4)) is runs[0]
    assert choose_run(runs, Goal(time=NOW)) is None


def test_times_need_a_zone():
    assert parse_moment("2026-12-25 14:05:00+01:00").utcoffset() == timedelta(hours=1)
    assert parse_moment("2026-12-25 14:05:00 Z") == datetime(
        2026, 12, 25, 14, 5, tzinfo=timezone.utc
    )
    with pytest.raises(ValueError, match="which time zone"):
        parse_moment("2026-12-25 14:05")
    with pytest.raises(ValueError, match="not a time"):
        parse_moment("this afternoon")


def fetched(archive, name, to):
    """What PostgreSQL does with restore_command."""
    command = fetch_command(archive).replace("%%", "\0").replace("%f", name)
    command = command.replace("%p", str(to)).replace("\0", "%")
    return subprocess.run(["sh", "-c", command], capture_output=True, check=False).returncode


def test_the_command_that_fetches_wal(tmp_path):
    archive = tmp_path / 'it\'s 100%f \\ "odd" $HOME' / SYSTEM
    put(archive, 1)
    put(archive / INCOMING, 2)
    (archive / "00000002.history").write_text("one")
    bad = put(archive, 3)
    bad.write_bytes(bad.read_bytes()[:-30])
    to = tmp_path / "to"
    for number in (1, 2):
        assert fetched(archive, segment_name(1, number, SIZE), to) == 0
        assert to.read_bytes() == content(number)
    assert fetched(archive, "00000002.history", to) == 0 and to.read_text() == "one"
    assert fetched(archive, "00000003.history", to) == 1  # there is none: the normal end
    assert fetched(archive, segment_name(1, 3, SIZE), to) > 125  # damage: recovery has to stop


def test_settings_are_quoted():
    assert config_lines({"a": "it's \\ here"}) == "a = 'it''s \\\\ here'\n"
    with pytest.raises(WalError, match="line break"):
        config_lines({"a": "x\ny"})


def test_folders_of_new_tablespaces(tmp_path):
    empty, used = tmp_path / "empty", tmp_path / "used"
    empty.mkdir()
    used.mkdir()
    (used / "PG_18").mkdir()
    assert tablespace_problem([str(empty), "pg_tblspc/123"]) is None
    assert "not empty" in tablespace_problem([str(empty), str(used)])
    assert "make that folder" in tablespace_problem([str(tmp_path / "missing")])


def test_commits_that_nobody_could_see_yet():
    snapshot = Snapshot.parse("100:105:101,103")
    assert [x for x in range(98, 108) if snapshot.sees(x)] == [98, 99, 100, 102, 104]
    # Written last, but not visible: stop before them.
    assert stop_before([(10, 100), (20, 104), (30, 103), (40, 105)], 50, snapshot) == 30
    assert stop_before([(10, 100), (20, 104)], 50, snapshot) == 50
    assert stop_before([(20, 106)], 50, snapshot) == 20
    assert stop_before([], 50, snapshot) == 50
    # 103 was written before 104, and is still invisible: nothing fits.
    assert stop_before([(10, 103), (20, 104)], 50, snapshot) is None
    # The WAL has 32 bits of the number, and they begin again at 0.
    late = Snapshot.parse(f"{2**32 - 2}:{2**32 + 5}:{2**32 + 3}")
    assert late.sees(2**32 - 5) and late.sees(4) and not late.sees(3) and not late.sees(5)
