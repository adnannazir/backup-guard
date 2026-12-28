"""Connections to Oracle Database, Data Pump jobs, and moving their files.

No Oracle software is needed here. python-oracledb speaks to the server directly, Data Pump runs
inside the server and is started through SQL, and its files travel over the same connection.
They exist in the server's directory object only for as long as a job needs them.
"""

from __future__ import annotations

import contextlib
import logging
import re
import shlex
import ssl
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from typing import IO, Any
from urllib.parse import unquote, urlsplit

from .config import SourceConfig
from .secrets import mask, register
from .tools import ToolError, part_of, password_from

log = logging.getLogger(__name__)

DEFAULT_DIRECTORY = "DATA_PUMP_DIR"
PIECE = 8 * 1024 * 1024  # of a file, for each round trip

_KEYS = {"host", "port", "service", "user", "password", "directory", "sslmode", "ssl_ca"}
_TLS = ("require", "verify-ca", "verify-full")


class OracleFailed(ToolError):
    """The server refused something. `code` is the number after ORA-."""

    def __init__(self, message: str, code: int = 0) -> None:
        super().__init__(message)
        self.code = code


def _driver() -> Any:
    try:
        import oracledb
    except ImportError:
        raise ToolError(f"Oracle needs the oracledb package. {part_of('oracle')}") from None
    return oracledb


def driver_version() -> str:
    return f"python-oracledb {_driver().__version__}"


def quote(name: str) -> str:
    if '"' in name or "\0" in name:  # not possible in Oracle either
        raise ToolError(f"not a valid name: {name!r}")
    return f'"{name}"'


@contextmanager
def _explained(what: str = "") -> Iterator[None]:
    """Turn the driver's errors into ours, without the web address that it adds."""
    oracledb = _driver()
    try:
        yield
    except oracledb.Error as exc:
        # Someone who stops the program must not get an error of the lost connection instead.
        cause = exc.__context__
        while cause is not None:
            if not isinstance(cause, Exception):
                raise cause from None
            cause = cause.__context__
        detail = exc.args[0] if exc.args else exc
        text = re.sub(r"\s*Help: https?://\S+", "", str(detail)).strip()
        text = mask(f"{what}: {text}" if what else text)
        raise OracleFailed(text, getattr(detail, "code", 0) or 0) from exc


class Connection:
    """A session. Every statement either works or raises OracleFailed."""

    def __init__(self, raw: Any) -> None:
        self.raw = raw

    def query(self, sql: str, **binds: Any) -> list[tuple]:
        with _explained(), self.raw.cursor() as cursor:
            cursor.execute(sql, binds)
            return cursor.fetchall()

    def run(self, sql: str, **binds: Any) -> None:
        with _explained(), self.raw.cursor() as cursor:
            cursor.execute(sql, binds)

    def call(self, block: str, outs: dict[str, Any], **binds: Any) -> dict[str, Any]:
        """Run a PL/SQL block. `outs` gives the types of the values that it returns."""
        with _explained(), self.raw.cursor() as cursor:
            variables = {name: cursor.var(kind) for name, kind in outs.items()}
            cursor.execute(block, {**binds, **variables})
            return {name: variable.getvalue() for name, variable in variables.items()}


@dataclass(frozen=True)
class Endpoint:
    host: str = "localhost"
    port: int = 1521
    service: str = ""
    user: str = "system"
    password: str = ""
    directory: str = DEFAULT_DIRECTORY
    sslmode: str | None = None
    ssl_ca: str | None = None

    def describe(self) -> str:
        return f"{self.user}@{self.host}:{self.port}/{self.service}/"

    def _tls(self) -> dict[str, Any]:
        if self.sslmode not in _TLS:
            return {}
        context = ssl.create_default_context(cafile=self.ssl_ca)
        context.check_hostname = False  # the driver does that itself, see below
        if self.sslmode == "require":
            context.verify_mode = ssl.CERT_NONE
        return {
            "protocol": "tcps",
            "ssl_context": context,
            "ssl_server_dn_match": self.sslmode == "verify-full",
        }

    @contextmanager
    def connect(self) -> Iterator[Connection]:
        oracledb = _driver()
        with _explained():
            raw = oracledb.connect(
                user=self.user,
                password=self.password,
                host=self.host,
                port=self.port,
                service_name=self.service,
                tcp_connect_timeout=15,
                expire_time=2,  # minutes: notice when the server is gone during a long wait
                program="backup-guard",
                **self._tls(),
            )
        conn = Connection(raw)
        try:
            # The log of a job is read by this program, so it has to be in a known language.
            conn.run("alter session set nls_language = 'AMERICAN' nls_territory = 'AMERICA'")
            yield conn
        finally:
            try:
                raw.close()
            except oracledb.Error as exc:  # it was lost: that cannot spoil a good result
                log.debug("closing the connection: %s", exc)


def source_endpoint(source: SourceConfig) -> Endpoint:
    return Endpoint(
        host=source.host,
        port=source.port,
        service=source.service or "",
        user=source.user,
        password=password_from(source.password_env or "ORACLE_PWD", bool(source.password_env))
        or "",
        directory=source.directory,
        sslmode=source.sslmode,
        ssl_ca=str(source.ssl_ca) if source.ssl_ca else None,
    )


def _parse_target(text: str) -> dict[str, str]:
    if text.startswith("oracle://"):
        url = urlsplit(text)
        if url.query:
            raise ToolError("an oracle:// address may hold user, password, host, port and service")
        found = {"host": url.hostname, "port": url.port, "user": url.username}
        found |= {"password": url.password, "service": url.path.strip("/") or None}
        return {k: unquote(str(v)) for k, v in found.items() if v is not None}
    try:
        pairs = [part.partition("=") for part in shlex.split(text)]
    except ValueError as exc:
        raise ToolError(f"not a valid connection string: {exc}") from None
    if bad := [key for key, eq, _ in pairs if not eq or key not in _KEYS]:
        raise ToolError(
            f"not a valid connection string: {mask(bad[0])!r}; use host=... port=... service=... "
            "user=... password=... directory=... sslmode=... ssl_ca=..."
        )
    return {key: value for key, _, value in pairs}


def target_endpoint(text: str, password_env: str | None = None) -> Endpoint:
    """Endpoint from 'host=... service=... user=...' or oracle://user@host:port/service."""
    parts = _parse_target(text)
    password = parts.pop("password", None)
    if password_env:
        password = password_from(password_env)
    elif password is None:
        password = password_from("ORACLE_PWD", required=False)
    register(password)
    port = parts.pop("port", "1521")
    if not port.isdigit():
        raise ToolError(f"not a valid connection string: port {port!r}")
    if not parts.get("service"):
        raise ToolError("the connection string needs a service, for example service=FREEPDB1")
    if parts.get("sslmode") not in (None, "disable", *_TLS):
        raise ToolError(f"not a valid connection string: sslmode {parts['sslmode']!r}")
    return replace(Endpoint(), port=int(port), password=password or "", **parts)


# ----------------------------------------------------------------------------- files

_READ = """
declare
  f bfile := bfilename(:directory, :name);
  part blob;
  amount integer := :amount;
  from_here integer := :position;
  to_there integer := 1;
begin
  dbms_lob.createtemporary(part, true);
  dbms_lob.fileopen(f, dbms_lob.file_readonly);
  dbms_lob.loadblobfromfile(part, f, amount, to_there, from_here);
  dbms_lob.fileclose(f);
  :part := part;
end;"""

_WRITE = """
declare
  part blob := :part;
  f utl_file.file_type;
  size_of_part integer := dbms_lob.getlength(part);
  position integer := 1;
begin
  f := utl_file.fopen(:directory, :name, :open_mode, 32767);
  while position <= size_of_part loop
    utl_file.put_raw(f, dbms_lob.substr(part, 32767, position), true);
    position := position + 32767;
  end loop;
  utl_file.fclose(f);
exception when others then
  if utl_file.is_open(f) then utl_file.fclose(f); end if;
  raise;
end;"""

_READ_TEXT = """
declare
  f bfile := bfilename(:directory, :name);
  text clob;
  to_there integer := 1;
  from_here integer := 1;
  context integer := dbms_lob.default_lang_ctx;
  warning integer;
begin
  dbms_lob.createtemporary(text, true);
  dbms_lob.fileopen(f, dbms_lob.file_readonly);
  if dbms_lob.getlength(f) > 0 then
    dbms_lob.loadclobfromfile(text, f, dbms_lob.lobmaxsize, to_there, from_here,
                              dbms_lob.default_csid, context, warning);
  end if;
  dbms_lob.fileclose(f);
  :text := text;
end;"""


def file_size(conn: Connection, directory: str, name: str) -> int | None:
    """None when there is no such file."""
    found = conn.call(
        "declare f bfile := bfilename(:directory, :name); begin"
        " if dbms_lob.fileexists(f) = 1 then :found := dbms_lob.getlength(f); end if; end;",
        {"found": int},
        directory=directory,
        name=name,
    )
    return found["found"]


def read_file(conn: Connection, directory: str, name: str, out: IO[bytes]) -> int:
    """Copy a file of the server into `out`. Returns its size."""
    size = file_size(conn, directory, name)
    if size is None:
        raise ToolError(f"{name} is not in the directory {directory} of the server")
    blob = _driver().DB_TYPE_BLOB
    done = 0
    while done < size:
        amount = min(PIECE, size - done)
        found = conn.call(
            _READ,
            {"part": blob},
            directory=directory,
            name=name,
            amount=amount,
            position=done + 1,
        )
        with _explained():
            data = found["part"].read()
        if len(data) != amount:
            raise ToolError(f"{name}: only {len(data)} bytes arrived instead of {amount}")
        out.write(data)
        done += amount
    return size


def write_file(conn: Connection, directory: str, name: str, source: IO[bytes]) -> int:
    """Copy `source` into a file of the server. Returns its size."""
    done = 0
    while data := source.read(PIECE):
        with _explained():
            part = conn.raw.createlob(_driver().DB_TYPE_BLOB)
            part.write(data)
        conn.run(
            _WRITE, part=part, directory=directory, name=name, open_mode="ab" if done else "wb"
        )
        done += len(data)
    if not done:
        raise ToolError("the file is empty")
    if (size := file_size(conn, directory, name)) != done:
        raise ToolError(f"{name}: {size} bytes arrived on the server instead of {done}")
    return done


def read_text(conn: Connection, directory: str, name: str) -> str:
    found = conn.call(_READ_TEXT, {"text": _driver().DB_TYPE_CLOB}, directory=directory, name=name)
    with _explained():
        return found["text"].read() or ""


def remove_files(server: Endpoint, *names: str) -> None:
    """Delete our files from the server. They hold data, so a failure is worth a warning."""
    try:
        with server.connect() as conn:
            for name in names:
                if file_size(conn, server.directory, name) is not None:
                    conn.run(
                        "begin utl_file.fremove(:directory, :name); end;",
                        directory=server.directory,
                        name=name,
                    )
    except ToolError as exc:
        log.warning("  delete %s in %s yourself: %s", ", ".join(names), server.directory, exc)


# ----------------------------------------------------------------------------- jobs

# What a job is told to do comes in lists, so that nothing has to be written into the block.
_START = """
declare
  h number;
  status ku$_Status;
  state varchar2(30);
  i integer;
  problem varchar2(4000);
  procedure settings is
  begin
    dbms_datapump.add_file(h, :dump_name, :directory,
                           filetype => dbms_datapump.ku$_file_type_dump_file, {reuse});
    dbms_datapump.add_file(h, :log_name, :directory,
                           filetype => dbms_datapump.ku$_file_type_log_file, reusefile => 1);
    {settings}
  end;
begin
  h := dbms_datapump.open(:operation, 'SCHEMA', null, :job_name);
  begin
    settings;
    dbms_datapump.start_job(h, cluster_ok => 0);
  exception when others then
    problem := substr(sqlerrm, 1, 1000);
    begin
      dbms_datapump.get_status(h, dbms_datapump.ku$_status_job_error, 0, state, status);
      if status.error is not null then
        i := status.error.first;
        while i is not null loop
          problem := substr(problem || '; ' || status.error(i).logtext, 1, 3000);
          i := status.error.next(i);
        end loop;
      end if;
    exception when others then null;
    end;
    begin
      dbms_datapump.stop_job(h, 1, 0);
    exception when others then null;
    end;
  end;
  :handle := h;
  :problem := problem;
end;"""

_STATE = """
declare
  status ku$_Status;
begin
  dbms_datapump.get_status(:handle, dbms_datapump.ku$_status_job_status, 0, :state, status);
end;"""

_ATTACH_AND_STOP = """
declare
  h number := dbms_datapump.attach(:job_name, user);
begin
  dbms_datapump.stop_job(h, 1, 0);
end;"""

_JOB_GONE = (31623, 31626)  # it ended, or this session is not attached to it
_NOT_OPENED = 31626
_OPENINGS = 8


def run_job(
    server: Endpoint,
    conn: Connection,
    operation: str,
    dump_name: str,
    job_name: str,
    settings: list[tuple[str, tuple[Any, ...]]],
    timeout: float | None,
) -> str:
    """Run a Data Pump job to its end and return its log. Whether it went well is in there.

    `settings` are calls such as ("metadata_filter", ("SCHEMA_EXPR", "IN ('SHOP')")).
    """
    log_name = f"{dump_name.rsplit('.', 1)[0]}.log"
    calls, binds = [], {}
    for number, (procedure, values) in enumerate(settings):
        names = [f"s{number}_{position}" for position in range(len(values))]
        binds |= dict(zip(names, values, strict=True))
        calls.append(f"dbms_datapump.{procedure}(h, {', '.join(f':{n}' for n in names)});")
    block = _START.format(
        reuse="reusefile => 1" if operation == "EXPORT" else "reusefile => null",
        settings="\n    ".join(calls) or "null;",
    )
    deadline = time.monotonic() + timeout if timeout else None
    conn.raw.action = job_name  # so that _stop() can find the session
    try:
        started = _open(
            conn,
            block,
            operation=operation,
            dump_name=dump_name,
            log_name=log_name,
            directory=server.directory,
            job_name=job_name,
            **binds,
        )
        if started["problem"]:
            raise ToolError(f"Data Pump did not start: {_flat(started['problem'])}")
        _wait_for_end(conn, started["handle"], deadline, timeout)
    except BaseException:
        _stop(server, conn, job_name)
        raise
    conn.raw.action = None  # an empty text would make the server hang up
    return read_text(conn, server.directory, log_name)


def _open(conn: Connection, block: str, **binds: Any) -> dict[str, Any]:
    """Start the job. Oracle may refuse to open one while another job, of anybody, starts or ends.

    Then there is no job yet, and nothing is left of it, so it can be tried again.
    """
    for attempt in range(1, _OPENINGS + 1):
        try:
            return conn.call(block, {"handle": int, "problem": str}, **binds)
        except OracleFailed as exc:
            if exc.code != _NOT_OPENED or attempt == _OPENINGS:
                raise
            log.debug("Oracle did not open the job, trying again: %s", exc)
            time.sleep(0.5 * attempt)
    raise AssertionError("not reached")


def _wait_for_end(
    conn: Connection, handle: int, deadline: float | None, timeout: float | None
) -> None:
    state, pause = None, 0.2
    while state not in ("COMPLETING", "COMPLETED", "STOPPED"):
        time.sleep(pause)
        pause = min(pause * 1.5, 3.0)
        if deadline and time.monotonic() > deadline:
            raise ToolError(f"Data Pump was stopped after {timeout:g} seconds (timeout)")
        try:
            state = conn.call(_STATE, {"state": str}, handle=handle)["state"]
        except OracleFailed as exc:
            if exc.code in _JOB_GONE:
                break
            raise
    try:  # it is about to end; until someone waits for it, it stays for another minute
        conn.call(
            "begin dbms_datapump.wait_for_job(:handle, :state); end;",
            {"state": str},
            handle=handle,
        )
    except OracleFailed as exc:
        if exc.code not in _JOB_GONE:
            raise


@contextmanager
def patience(conn: Connection, seconds: float) -> Iterator[None]:
    """A job that hangs does not answer, not even when it is told to stop."""
    before = conn.raw.call_timeout
    conn.raw.call_timeout = int(seconds * 1000)
    try:
        yield
    finally:
        conn.raw.call_timeout = before


# The processes of a job live a little longer than the job, and may still make its file. The same
# goes for our session if it was cut off while it was starting the job.
_ALIVE = """
select 'job' from user_datapump_jobs where job_name = :name and state <> 'NOT RUNNING'
union all
select 'session' from v$session where action = :name"""


def _stop(server: Endpoint, conn: Connection, job_name: str) -> None:
    """End the job for good, because it lives in the server and would go on without us."""
    with contextlib.suppress(Exception):
        conn.raw.call_timeout = 5000
        conn.raw.close()
    deadline = time.monotonic() + 120
    try:
        while _tell_to_stop(server, job_name):
            if time.monotonic() > deadline:
                raise ToolError("it does not stop")
            time.sleep(0.5)
    except ToolError as exc:
        log.warning("  the Data Pump job %s may still be running: %s", job_name, exc)


def _tell_to_stop(server: Endpoint, job_name: str) -> bool:
    """False when nothing is left of the job."""
    with server.connect() as conn:
        alive = conn.query(_ALIVE, name=job_name)
        if ("job",) in alive:
            try:
                with patience(conn, 15):
                    conn.run(_ATTACH_AND_STOP, job_name=job_name)
            except OracleFailed as exc:  # it is not ready for that, or has just ended
                log.debug("stopping the job: %s", exc)
    return bool(alive)


def remove_old_jobs(conn: Connection, prefix: str) -> None:
    """Jobs whose program or server died. The first kind is still running."""

    def left(sql: str) -> list[str]:
        return [name for (name,) in conn.query(sql + " like :prefix || '%'", prefix=prefix)]

    running = "select job_name from user_datapump_jobs where state <> 'NOT RUNNING' and job_name"
    for name in left(running):
        log.info("  stopping the job %s, which has lost its program", name)
        try:
            with patience(conn, 60):
                conn.run(_ATTACH_AND_STOP, job_name=name)
        except OracleFailed as exc:
            if exc.code not in _JOB_GONE:
                raise
    deadline = time.monotonic() + 120
    while still := left(running):
        if time.monotonic() > deadline:
            raise ToolError(f"the Data Pump job {still[0]} is still running and does not stop")
        time.sleep(1)
    # Each job keeps its state in a table that has its name.
    for name in left(
        "select j.job_name from user_datapump_jobs j join user_tables t"
        " on t.table_name = j.job_name where j.job_name"
    ):
        log.info("  removing what is left of the job %s", name)
        conn.run(f"drop table {quote(name)} purge")


def _flat(text: str) -> str:
    return re.sub(r"\s*\n\s*", " ", mask(text)).strip()


@dataclass
class JobLog:
    """The errors in the log of a job, each with the lines that explain it."""

    errors: list[str]
    complete: bool

    @classmethod
    def parse(cls, text: str) -> JobLog:
        errors: list[list[str]] = []
        inside = False
        for line in text.splitlines():
            starts = re.match(r"(>>> )?ORA-(\d{5}): ", line)
            if starts and (starts[1] or not inside or starts[2].startswith(("31", "39"))):
                errors.append([line])
                inside = True
            elif inside and (starts or re.match(r"(PLS-\d|PL/SQL: |BEGIN |Failing sql is)", line)):
                errors[-1].append(line)
            elif inside and errors[-1][-1].startswith("Failing sql is"):
                errors[-1].append(line)  # the statement itself, on one line
            else:
                inside = False
        done = re.search(
            r"^Job \".*\" (successfully completed|completed with \d+ error)", text, re.M
        )
        return cls([_flat("\n".join(e)) for e in errors], bool(done))
