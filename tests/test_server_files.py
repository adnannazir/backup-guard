"""What SQL Server and SAP HANA need, as far as it can be tested without such a server."""

from __future__ import annotations

import gzip
import stat
import tarfile
from pathlib import Path

import pytest
from pydantic import ValidationError

from backup_guard import hana, hanatools, secrets, sqlserver, sqlservertools
from backup_guard.config import Config
from backup_guard.shared import SharedFolder
from backup_guard.tools import ToolError


def config(tmp_path, engine="sqlserver", **source) -> Config:
    data = {"engine": engine, "server_dir": "/share", **source}
    return Config.model_validate({"source": data, "backup": {"storage": str(tmp_path)}})


# ------------------------------------------------------------------------ the shared folder


@pytest.mark.parametrize(
    ("server_dir", "expected"),
    [
        ("/share", "/share/x.bak"),
        ("/share/", "/share/x.bak"),
        ("C:\\Transfer", "C:\\Transfer\\x.bak"),
        ("d:\\", "d:\\x.bak"),
        ("\\\\nas\\sql dir\\", "\\\\nas\\sql dir\\x.bak"),
    ],
)
def test_paths_on_the_server(server_dir, expected):
    assert SharedFolder(server_dir, Path("/here")).on_server("x.bak") == expected


def test_files_are_moved_or_packed(tmp_path):
    folder = SharedFolder("/share", tmp_path / "share")
    folder.local_dir.mkdir(mode=0o700)
    (folder.make("a")).write_bytes(b"one")
    folder.take("a", tmp_path / "a.bak", 6)
    assert (tmp_path / "a.bak").read_bytes() == b"one" and not folder.here("a").exists()
    (folder.make("b")).write_bytes(b"two")
    folder.take("b", tmp_path / "b.bak.gz", 6)
    assert gzip.decompress((tmp_path / "b.bak.gz").read_bytes()) == b"two"
    assert folder.names("b") == ["b"]
    folder.remove("b", "not there")
    assert folder.names("") == []


def test_a_folder_that_is_not_there(tmp_path):
    folder = SharedFolder("/share", tmp_path / "share")
    assert "is not there" in folder.problem()
    with pytest.raises(ToolError, match="No such file"):
        folder.make("x")
    with pytest.raises(ToolError, match="No such file"):
        folder.names("x")


# --------------------------------------------------------------------- connection strings


def test_sqlserver_targets(tmp_path, monkeypatch):
    monkeypatch.setenv("PW", "from-env")
    end = sqlservertools.target_endpoint(
        r"host=db user=u server_dir='C:\My Transfer' local_dir=/mnt/x sslmode=verify-full", "PW"
    )
    assert (end.host, end.port, end.user, end.password) == ("db", 1433, "u", "from-env")
    assert end.server_dir == r"C:\My Transfer" and end.local_dir == "/mnt/x"
    assert end.sslmode == "verify-full"
    end = sqlservertools.target_endpoint("sqlserver://u:p%40ssword@db:1444?server_dir=/a%20b")
    assert (end.port, end.password) == (1444, "p@ssword")
    assert end.server_dir == end.local_dir == "/a b" and end.sslmode == "require"
    assert "p@ssword" not in secrets.mask("it is p@ssword") and "p@ssword" not in end.describe()


def test_hana_targets(monkeypatch):
    monkeypatch.setenv("HANA_PWD", "from-env")
    end = hanatools.target_endpoint("host=db server_dir=/a")
    assert (end.port, end.user, end.password) == (30013, "SYSTEM", "from-env")
    assert (end.tenant_user, end.tenant_password) == ("SYSTEM", "from-env")
    end = hanatools.target_endpoint(
        "hana://u:p1@db:39017?server_dir=/a&local_dir=/b&tenant_user=T&tenant_password=p2&sslmode=disable"
    )
    assert (end.port, end.user, end.tenant_user, end.tenant_password) == (39017, "u", "T", "p2")
    assert end.local_dir == "/b" and end.sslmode == "disable"


@pytest.mark.parametrize("module", [sqlservertools, hanatools])
@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("host=db", "server_dir"),
        ("host=db server_dir=/a port=x", "port 'x'"),
        ("host=db server_dir=/a dbname=x", "'dbname'"),
        ("host=db server_dir=/a sslmode=maybe", "sslmode 'maybe'"),
        ("host=db server_dir='/a", "not a valid connection string"),
    ],
)
def test_bad_targets(module, text, message):
    with pytest.raises(ToolError, match=message):
        module.target_endpoint(text)


# -------------------------------------------------------------------------- configuration


def test_configuration(tmp_path):
    source = config(tmp_path).source
    assert (source.port, source.user) == (1433, "sa")
    source = config(tmp_path, "hana", tenant_user="X").source
    assert (source.port, source.user) == (30013, "SYSTEM")


@pytest.mark.parametrize(
    ("source", "more", "message"),
    [
        ({"engine": "sqlserver"}, {}, "needs a server_dir"),
        ({"engine": "hana"}, {}, "needs a server_dir"),
        ({"engine": "mysql", "server_dir": "/x"}, {}, "are for SQL Server and SAP HANA"),
        ({"engine": "sqlserver", "server_dir": "/x", "tenant_user": "x"}, {}, "for SAP HANA"),
        ({"engine": "sqlserver", "server_dir": "/x"}, {"physical": {}}, "not for this engine"),
        ({"engine": "hana", "server_dir": "/x"}, {"binlog": {}}, "for MySQL and MariaDB"),
        ({"engine": "hana", "server_dir": "/x", "service": "x"}, {}, "for Oracle only"),
    ],
)
def test_bad_configuration(tmp_path, source, more, message):
    data = {"source": source, "backup": {"storage": str(tmp_path)}, **more}
    with pytest.raises(ValidationError, match=message):
        Config.model_validate(data)


def test_options_of_others_are_refused(tmp_path):
    for option in ({"block_ddl": True}, {"mysqldump_args": ["--skip-events"]}):
        data = {
            "source": {"engine": "sqlserver", "server_dir": "/x"},
            "backup": {"storage": str(tmp_path), **option},
        }
        with pytest.raises(ValidationError, match="for MySQL and MariaDB"):
            Config.model_validate(data)


# ----------------------------------------------------------------------------- SQL Server


def test_where_restored_files_go():
    files = [
        {"LogicalName": "Shop", "Type": "D"},
        {"LogicalName": "Shop_log", "Type": "L"},
        {"LogicalName": "More", "Type": "D"},
        {"LogicalName": "Memory", "Type": "S"},
    ]
    moves = sqlserver.file_moves(files, "a/b ü", "/data/", "/logs/")
    paths = [path for _, path in moves]
    assert [name for name, _ in moves] == ["Shop", "Shop_log", "More", "Memory"]
    assert paths[0].startswith("/data/a_b___") and paths[0].endswith("_1.mdf")
    assert paths[1].startswith("/logs/") and paths[1].endswith("_2.ldf")
    assert paths[2].endswith("_3.ndf") and paths[3].endswith("_4")
    other = sqlserver.file_moves(files, "a/b ö", "D:\\Data\\", "L:\\")
    assert other[0][1].startswith("D:\\Data\\a_b___") and other[1][1].startswith("L:\\a_b")
    assert other[0][1].split("\\")[-1] != paths[0].split("/")[-1]  # two names, two files


def test_backup_files(tmp_path):
    path = tmp_path / "x.bak"
    path.write_bytes(b"TAPE" + b"x" * 70_000)
    assert sqlserver.backup_problem(path, 70_004) is None
    assert "instead of" in sqlserver.backup_problem(path, 80_000)
    path.write_bytes(b"nothing like it")
    assert "is not a SQL Server backup" in sqlserver.backup_problem(path, None)
    packed = tmp_path / "x.bak.gz"
    packed.write_bytes(gzip.compress(b"MSSQLBAK" + b"x" * 70_000)[:-20])
    assert "cannot be read" in sqlserver.backup_problem(packed, 70_008)


def test_names_and_texts():
    assert sqlservertools.quote("a]b") == "[a]]b]"
    assert sqlservertools.text("it's") == "N'it''s'"
    assert hanatools.quote('a"b') == '"a""b"'
    assert hanatools.tenant_name("shop_1") == "SHOP_1"
    for bad in ("", "a b", "a;b", "a-b", '"a"'):
        with pytest.raises(ToolError):
            hanatools.tenant_name(bad)


class _Certificate:
    """Just enough of one from pyOpenSSL."""

    def __init__(self, names: list[str], common: str = "x") -> None:
        import datetime
        import ipaddress

        from cryptography import x509
        from cryptography.hazmat.primitives import hashes
        from cryptography.hazmat.primitives.asymmetric import ec

        key = ec.generate_private_key(ec.SECP256R1())
        subject = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, common)])
        now = datetime.datetime(2026, 1, 1)
        made = (
            x509.CertificateBuilder()
            .subject_name(subject)
            .issuer_name(subject)
            .public_key(key.public_key())
            .serial_number(1)
            .not_valid_before(now)
            .not_valid_after(now + datetime.timedelta(days=9))
        )
        if names:
            entries = [
                x509.IPAddress(ipaddress.ip_address(n)) if n[0].isdigit() else x509.DNSName(n)
                for n in names
            ]
            made = made.add_extension(x509.SubjectAlternativeName(entries), False)
        self.made = made.sign(key, hashes.SHA256())

    def to_cryptography(self):
        return self.made


@pytest.mark.parametrize(
    ("names", "host", "fits"),
    [
        (["db.example"], "DB.example", True),
        (["db.example"], "xdb.example", False),
        (["*.example"], "db.example", True),
        (["*.example"], "a.db.example", False),
        (["*.example"], "example", False),
        (["10.0.0.5"], "10.0.0.5", True),
        (["10.0.0.5"], "10.0.0.6", False),
        (["db.example"], "x", False),  # the common name does not count then
        ([], "x", True),
        ([], "y", False),
    ],
)
def test_host_names_in_certificates(names, host, fits):
    pytest.importorskip("cryptography")
    assert sqlservertools.is_for_host(_Certificate(names), host) is fits


# ------------------------------------------------------------------------------- SAP HANA


@pytest.mark.parametrize("name", ["T.tar", "T.tar.gz"])
def test_hana_files_are_kept_together(tmp_path, name):
    folder = SharedFolder("/share", tmp_path / "share")
    folder.local_dir.mkdir(mode=0o700)
    for part, content in (("0_1", b"small"), ("2_1", b"x" * 100_000)):
        folder.make(f"old_databackup_{part}").write_bytes(content)
    out = tmp_path / name
    hana.pack(folder, "old", folder.names("old"), out, 1)
    parts = {"databackup_0_1": 5, "databackup_2_1": 100_000}
    assert hana.contents(out) == parts
    engine = hana.Hana()
    assert engine.dump_problem(out, {"parts": parts}) is None
    assert engine.dump_problem(out, {"parts": {}})
    made = hana.unpack(out, folder, "new")
    assert made == ["new_databackup_0_1", "new_databackup_2_1"]
    assert folder.here(made[1]).read_bytes() == b"x" * 100_000
    assert stat.S_IMODE(folder.here(made[0]).stat().st_mode) == 0o600
    out.write_bytes(out.read_bytes()[: -3000 if name.endswith("tar") else -9])
    if name.endswith("gz"):
        assert "cannot be read" in engine.dump_problem(out, {"parts": parts})


def test_a_strange_tar_file_is_not_unpacked(tmp_path):
    folder = SharedFolder("/share", tmp_path)
    path = tmp_path / "x.tar"
    with tarfile.open(path, "w") as tar:
        tar.add(__file__, "../../etc/passwd")
    with pytest.raises(ToolError, match="is not a SAP HANA backup"):
        hana.unpack(path, folder, "new")


def test_settings_that_may_be_secrets_are_left_out():
    class Conn:
        def query(self, sql, *_):
            if "m_databases" in sql:
                return [("HDB", "YES"), ("OLD", "NO"), ("BACKUP_GUARD_RT_X", "YES")]
            return [
                ("global.ini", "SYSTEM", "", "persistence", "log_mode", "it's"),
                ("global.ini", "SYSTEM", "", "mail", "smtp_password", "hidden"),
                ("indexserver.ini", "DATABASE", "HDB", "sql", "a", "1"),
                ("indexserver.ini", "DATABASE", "BACKUP_GUARD_RT_X", "sql", "a", "1"),
            ]

    found = list(hana.setting_statements(Conn()))
    text = "\n".join(found)
    assert len(found) == 5 and "hidden" not in text and "RT_X" not in text
    assert "('persistence', 'log_mode') = 'it''s';" in text
    assert "('indexserver.ini', 'DATABASE', 'HDB') SET ('sql', 'a') = '1';" in text
    assert "tenant (stopped): CREATE DATABASE OLD" in text
