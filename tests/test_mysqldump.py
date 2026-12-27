"""Reading and adapting the text of a dump, without a server."""

import random

import pytest

from backup_guard.binlog import Position
from backup_guard.mysql import (
    MySQL,
    _covers,
    _needs_other_database,
    _without_password,
    missing_rights,
)
from backup_guard.mysqldump import (
    DumpScanner,
    Rewriter,
    count_rows,
    only_views,
    position_line,
)
from backup_guard.mysqltools import Endpoint, program_version
from backup_guard.tools import ToolError


def scan(text: str) -> DumpScanner:
    scanner = DumpScanner()
    for line in text.encode().splitlines(keepends=True):
        scanner.feed(line)
    return scanner


@pytest.mark.parametrize(
    ("values", "rows"),
    [
        (rb"(1);", 1),
        (rb"(1),(2),(3);", 3),
        (rb"(1,'a),(b'),(2,'c');", 2),
        (rb"(1,'it\'s ),('),(2,'');", 2),
        (rb"(1,'ends with \\'),(2,'\\\'),(');", 2),
        (rb"(1,'doubled '' quote),('),(2,NULL);", 2),
        (rb"(0x2C28,1.5e3,-1),(NULL,NULL,NULL);", 2),
        (rb"", 0),
    ],
)
def test_count_rows(values, rows):
    assert count_rows(values) == rows


def test_count_rows_with_random_strings():
    rng = random.Random(7)
    for _ in range(3000):
        rows = []
        for _ in range(rng.randint(1, 6)):
            text = "".join(rng.choice("'\\(),x\"") for _ in range(rng.randint(0, 9)))
            escaped = text.replace("\\", "\\\\").replace("'", "\\'").replace('"', '\\"')
            rows.append(f"({rng.randint(0, 9)},'{escaped}')")
        assert count_rows((",".join(rows) + ";\n").encode()) == len(rows), rows


MYSQL = """\
-- MySQL dump 10.13
CREATE TABLE `a``b` (
  `id` int COMMENT 'CREATE TABLE `no` ('
);
INSERT INTO `a``b` VALUES (1),(2);
INSERT INTO `a``b` VALUES (3);
CREATE TABLE `gen),(` (
INSERT INTO `gen),(` (`x``),(y`, `z`) VALUES (1,'),('),(2,'');
CREATE TABLE `empty` (
DELIMITER ;;
CREATE DEFINER=`root`@`%` PROCEDURE `p`()
begin
CREATE TABLE `not_mine` (a int);
INSERT INTO `not_mine` VALUES (1),(2);
end ;;
DELIMITER ;
CREATE TABLE `last` (
-- Dump completed on 2026-12-25  9:27:08
"""

MARIADB = """\
CREATE TABLE `t` (
INSERT INTO `t` VALUES
(1,'a;'),
(2,'(b'),
(3,'),(');
INSERT INTO `t` VALUES
(4,'d');
CREATE TABLE `u` (
-- Dump completed on 2026-12-25  9:27:08
"""


def test_scan_mysql():
    found = scan(MYSQL)
    assert found.rows == {"a`b": 3, "gen),(": 2, "empty": 0, "last": 0}
    assert found.complete


def test_scan_mariadb():
    found = scan(MARIADB)
    assert found.rows == {"t": 4, "u": 0}
    assert found.complete


def test_a_dump_without_its_end_is_not_complete():
    assert not scan(MYSQL.rsplit("\n", 2)[0]).complete
    assert not scan("").complete


def test_an_unknown_kind_of_insert_is_an_error():
    with pytest.raises(ValueError, match="cannot read this line"):
        scan("INSERT INTO t SELECT 1;\n")


def rewrite(text: str, **options) -> str:
    rewriter = Rewriter("shop", "copy", **options)
    return b"".join(rewriter.lines(text.encode().splitlines(keepends=True))).decode()


def test_rewriting_touches_definitions_only():
    dump = """\
INSERT INTO `t` VALUES (1,'DEFINER=`root`@`%` and `shop`.`x`');
/*!50003 CREATE*/ /*!50017 DEFINER=`ro``ot`@`%`*/ /*!50003 TRIGGER `t1` BEFORE INSERT ON `t` */;;
CREATE DEFINER=`app`@`10.0.%` PROCEDURE `p`()
  select 'DEFINER=`root`@`%`';
/*!50013 DEFINER=`app`@`%` SQL SECURITY DEFINER */
/*!50001 VIEW `v` AS select `shop`.`t`.`id` AS `id` from `t` */;
"""
    kept = rewrite(dump)
    assert kept == dump.replace("select `shop`.`t`.`id`", "select `copy`.`t`.`id`")
    dropped = rewrite(dump, drop_definers=True)
    assert dropped.count("DEFINER=") == 2  # in the data and in the body of the procedure
    assert "/*!50017 */" in dropped and "CREATE  PROCEDURE `p`()" in dropped


def test_events_of_a_copy_are_switched_off():
    dump = (
        "/*!50106 CREATE*/ /*!50117 DEFINER=`root`@`%`*/ /*!50106 EVENT `e` ON SCHEDULE EVERY 1 DAY"
        " ON COMPLETION NOT PRESERVE ENABLE DO select ' ENABLE DO ' */ ;;\n"
    )
    assert rewrite(dump) == dump
    off = rewrite(dump, disable_events=True)
    assert off == dump.replace("PRESERVE ENABLE", "PRESERVE DISABLE")


def test_views_are_found_by_the_line_an_error_names():
    rewriter = Rewriter("shop", "copy")
    list(
        rewriter.lines(
            [b"-- x\n", b"/*!50001 CREATE */\n", b"/*!50013 */\n", b"/*!50001 VIEW `v` */\n"]
        )
    )
    assert rewriter.views_at == {2: "v", 3: "v", 4: "v"}


READ_ALL = "GRANT SELECT, SHOW VIEW, EVENT, TRIGGER ON *.* TO `b`@`%`"


@pytest.mark.parametrize(
    ("grants", "args", "missing"),
    [
        ([READ_ALL], [], []),
        (["GRANT ALL PRIVILEGES ON *.* TO `b`@`%` WITH GRANT OPTION"], [], []),
        (
            ["GRANT USAGE ON *.* TO `b`@`%`"],
            ["--skip-routines"],
            ["EVENT", "SELECT", "SHOW VIEW", "TRIGGER"],
        ),
        (["GRANT SELECT, SHOW VIEW ON *.* TO `b`@`%`"], ["--skip-events"], ["TRIGGER"]),
        (
            [
                "GRANT SELECT, SHOW VIEW, EVENT, TRIGGER ON `sh%`.* TO `b`@`%`",
                "GRANT SHOW_ROUTINE ON *.* TO `b`@`%`",
            ],
            [],
            [],
        ),
        (
            [
                "GRANT SELECT, SHOW VIEW, EVENT, TRIGGER ON `shop`.* TO `b`@`%`",
                "GRANT SELECT ON `mysql`.`proc` TO `b`@`%`",
            ],
            [],
            [],
        ),
        (
            ["GRANT SELECT, SHOW VIEW, EVENT, TRIGGER ON `shop`.* TO `b`@`%`"],
            [],
            ["SELECT ON *.* (to see functions and procedures)"],
        ),
        (
            ["GRANT SELECT, SHOW VIEW, EVENT, TRIGGER ON `other`.* TO `b`@`%`"],
            ["--skip-routines"],
            ["EVENT", "SELECT", "SHOW VIEW", "TRIGGER"],
        ),
        ([READ_ALL, "GRANT SELECT ON `shop`.`one` TO `b`@`%`"], [], []),
        ([READ_ALL, "REVOKE SELECT ON `shop`.* FROM `b`@`%`"], [], ["SELECT"]),
        (
            ["GRANT SELECT (`a`, `b`), INSERT ON `shop`.`t` TO `b`@`%`"],
            ["--skip-routines"],
            ["EVENT", "SELECT", "SHOW VIEW", "TRIGGER"],
        ),
    ],
)
def test_missing_rights(grants, args, missing):
    assert missing_rights(grants, "shop", args) == missing


def test_wildcards_in_grants():
    assert _covers("`sh_p`", "shop") and _covers("`%`", "shop") and _covers("`shop`", "shop")
    assert not _covers("`sh\\_p`", "shop") and _covers("`sh\\_p`", "sh_p")
    assert not _covers("`shop`", "shop2") and not _covers("`s.*`", "shop")


def test_accounts_without_passwords_are_locked():
    for statement in (
        "CREATE USER `a`@`%` IDENTIFIED WITH 'caching_sha2_password' AS 0x2441 ACCOUNT UNLOCK",
        "CREATE USER `a`@`%` IDENTIFIED BY PASSWORD '*2470C0C06DEE42FD1618BB99005ADCA2EC9D1E19'",
        "CREATE USER `a`@`%` IDENTIFIED VIA mysql_native_password USING '*2441' OR unix_socket",
        "CREATE USER `a`@`%` IDENTIFIED WITH 'x' AS '$A$\\'2441' REQUIRE NONE ACCOUNT LOCK",
    ):
        text = _without_password(statement)
        assert "2441" not in text and "2470" not in text
        assert text.count("ACCOUNT LOCK") == 1 and "UNLOCK" not in text


@pytest.mark.parametrize(
    ("number", "message", "expected"),
    [
        (1049, "Unknown database 'crm'", True),
        (1146, "Table 'crm.people' doesn't exist", True),
        (1146, "Table 'copy.people' doesn't exist", False),
        (1146, "Table 'copy.v_cross' doesn't exist", True),
        (1305, "FUNCTION crm.f does not exist", True),
        (1356, "View 'copy.v_cross' references invalid table(s) or column(s)", True),
        (1064, "You have an error in your SQL syntax near 'crm.x'", False),
    ],
)
def test_errors_about_other_databases(number, message, expected):
    assert _needs_other_database(number, message, "copy", ["v_cross"]) is expected


def test_reading_the_errors_of_the_client():
    engine, views = MySQL(), {7: "v_cross", 9: "v_on_it", 11: "v_bad"}
    cross = "ERROR 1146 (42S02) at line 7: Table 'crm.people' doesn't exist\n"
    on_it = "ERROR 1356 (HY000) at line 9: View 'copy.v_cross' references invalid table(s)\n"
    assert engine._judge(cross + on_it, "copy", views, lenient=True) == ["v_cross", "v_on_it"]
    assert engine._judge("", "copy", views, lenient=True) == []
    for text, wanted in (
        (cross + "ERROR 1054 (42S22) at line 11: Unknown column 'x' in 'field list'\n", "column"),
        ("ERROR 1062 (23000) at line 3: Duplicate entry '1'\n", "line 3: Duplicate"),
        ("ERROR 1418 (HY000) at line 3: This function has none of\n", "--skip-log-bin"),
        ("ERROR: Unknown command\n", "Unknown command"),
        (cross + "ERROR 2013 (HY000): Lost connection\n", "Lost connection"),
    ):
        with pytest.raises(ToolError, match=wanted):
            engine._judge(text, "copy", views, lenient=True)
    with pytest.raises(ToolError, match="crm.people"):  # a real restore says everything
        engine._judge(cross, "copy", views, lenient=False)


@pytest.mark.parametrize(
    "line",
    [
        b"-- CHANGE MASTER TO MASTER_LOG_FILE='binlog.000012', MASTER_LOG_POS=4711;\n",
        b"-- CHANGE REPLICATION SOURCE TO SOURCE_LOG_FILE='binlog.000012', SOURCE_LOG_POS=4711;\n",
    ],
)
def test_the_position_of_a_dump(line):
    scanner = DumpScanner()
    for text in (b"-- some comment\n", line, b"CREATE TABLE `t` (\n", line.replace(b"12", b"13")):
        scanner.feed(text)
    assert scanner.position == ("binlog.000012", 4711)


def test_only_the_views_that_are_wanted():
    dump = [
        b"CREATE TABLE `t` (\n",
        b"-- Final view structure for view `a`\n",
        b"/*!50001 VIEW `a` AS select 1 */;\n",
        b"-- Final view structure for view `b``c`\n",
        b"/*!50001 VIEW `b``c` AS select 1 */;\n",
        b"/*!40103 SET TIME_ZONE=@OLD_TIME_ZONE */;\n",
        b"/*!40101 SET SQL_MODE=@OLD_SQL_MODE */;\n",
    ]
    assert list(only_views(dump, ["b`c"])) == [dump[4]]
    assert list(only_views(dump, ["a"])) == [dump[2]]


# ----------------------------------------------------------------------------- old servers


@pytest.mark.parametrize(("version", "fits"), [("5.6.51", False), ("5.7.44", True)])
def test_programs_that_are_too_old(tmp_path, version, fits):
    program = tmp_path / "mysqldump"
    program.write_text(f"#!/bin/sh\necho 'mysqldump  Ver 10.13 Distrib {version}, for Linux'\n")
    program.chmod(0o755)
    if fits:
        assert program_version(str(program), False) == (5, 7)
        return
    with pytest.raises(ToolError, match="too old; use the programs of MySQL 8"):
        program_version(str(program), False)


@pytest.mark.parametrize(
    ("said", "wrong"),
    [("[SSL: WRONG_VERSION_NUMBER] wrong version number", ToolError), ("timed out", OSError)],
)
def test_a_server_with_an_old_kind_of_tls(monkeypatch, said, wrong):
    pymysql = pytest.importorskip("pymysql")

    def connect(**_options):
        if wrong is OSError:
            raise OSError(said)
        raise pymysql.err.OperationalError(2003, f"Can't connect to MySQL server ({said})")

    monkeypatch.setattr(pymysql, "connect", connect)
    with pytest.raises(wrong, match="sslmode" if wrong is ToolError else said):
        with Endpoint(host="old").connect():
            pass


def test_a_mode_that_mysql_8_refuses():
    line = b"/*!50003 SET sql_mode              = 'STRICT_TRANS_TABLES,NO_AUTO_CREATE_USER' */ ;\n"
    row = b"INSERT INTO `t` VALUES ('NO_AUTO_CREATE_USER');\n"
    changed = list(Rewriter("a", "b", forget_mode=True).lines([line, row]))
    assert changed == [line.replace(b",NO_AUTO_CREATE_USER", b""), row]
    assert list(Rewriter("a", "b").lines([line, row])) == [line, row]


def test_the_position_in_a_dump():
    line = position_line(Position.of("binlog.000012", 4711))
    scanner = DumpScanner()
    scanner.feed(line)
    assert scanner.position == ("binlog.000012", 4711) and not scanner.reading
    scanner.feed(b"-- MySQL dump 10.13  Distrib 8.4.0, for Linux (x86_64)\n")
    assert not scanner.reading
    scanner.feed(b"-- Table structure for table `t`\n")
    assert scanner.reading
