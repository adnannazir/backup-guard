"""Backups that are encrypted on the disk where they are kept.

    <storage>/2026-12-15T020000Z/
        shop.dump.age            an ordinary age file, with the dump in it
        manifest.json            stays readable: names, sizes, checksums, results
    <storage>/wal/<system identifier>/
        000000010000000000000005.gz.age
        sealed.jsonl             a checksum and a few facts about each encrypted file

The database programs write plain files, so each file of a backup is first written as it is, then
encrypted, and then deleted. Encrypting takes only the public key. What has to be known about a
file without its secret key is written down beside it: in the manifest of the run, or for the WAL
and the binary log in sealed.jsonl.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import logging
import os
import shutil
import tempfile
import time
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import IO, Any

from .config import Config, EncryptionConfig
from .crypto import (
    SUFFIX,
    CryptoError,
    NoKey,
    encrypt_file,
    fits,
    is_sealed,
    keyring,
    load_identities,
    need_key,
    open_file,
    parse_recipients,
    plain_name,
)
from .manifest import Run, fsync_path

log = logging.getLogger(__name__)

FACTS = "sealed.jsonl"
_PLAIN = ".plain-"
_STALE = 86400  # seconds after which a folder with readable files must be a dead process's
_NOT_SECRET = ("backup_manifest",)  # kinds of files that stay readable


class Settings:
    """What the readers need to know from the config."""

    work_dir: Path | None = None


settings = Settings()


def prepare(cfg: Config) -> None:
    """Make the secret keys in the config known. They are read only when a file needs one."""
    if enc := cfg.backup.encryption:
        keyring.use(enc.identity_file)
        settings.work_dir = enc.work_dir
    if cfg.remote and cfg.remote.encryption:
        keyring.use(cfg.remote.encryption.identity_file)


# ----------------------------------------------------------------------------- writing


class _Hashing:
    """A file that is hashed while it is written."""

    def __init__(self, fh: IO[bytes]) -> None:
        self._fh = fh
        self.digest = hashlib.sha256()
        self.size = 0

    def write(self, data: bytes) -> int:
        self.digest.update(data)
        self.size += len(data)
        return self._fh.write(data)

    def flush(self) -> None:
        self._fh.flush()


@dataclass(frozen=True)
class Sealed:
    path: Path
    size: int
    sha256: str
    plain_size: int
    plain_sha256: str


class Sealer:
    """Encrypts files for the public keys in the config."""

    def __init__(self, enc: EncryptionConfig) -> None:
        texts = enc.all_recipients()
        self.recipients = parse_recipients(texts)
        # Without the comment of an SSH key, which mostly names a person and a computer.
        self.names = [" ".join(text.split()[:2]) for text in texts]
        self.work_dir = getattr(enc, "work_dir", None)
        self._readable: bool | None = None

    @property
    def readable(self) -> bool:
        """Whether a secret key is here that opens what this encrypts."""
        if self._readable is None:
            try:
                self._readable = bool(keyring) and fits(keyring.keys(), self.recipients)
            except NoKey as exc:
                log.warning("encryption: %s", exc)
                self._readable = False
        return self._readable

    def seal(self, source: Path, target: Path) -> Sealed:
        """Encrypt `source`, which stays, to `target`, which is complete as soon as it is there."""
        temporary = target.with_name(f".tmp-{target.name}")
        try:
            with temporary.open("wb") as raw:
                out = _Hashing(raw)
                plain = encrypt_file(source, out, self.recipients)
            temporary.chmod(0o600)
            fsync_path(temporary)
            temporary.rename(target)
        except BaseException:
            temporary.unlink(missing_ok=True)
            raise
        size = source.stat().st_size
        return Sealed(target, out.size, out.digest.hexdigest(), size, plain)


def sealer_for(cfg: Config) -> Sealer | None:
    """None when local backups are not encrypted. Raises CryptoError when the keys are wrong."""
    enc = cfg.backup.encryption
    if enc is None:
        return None
    prepare(cfg)
    sealer = Sealer(enc)
    if enc.identity_file:
        try:
            keys = load_identities(enc.identity_file)
        except CryptoError as exc:  # it may be on a disk that is away; a backup needs no key
            log.warning("encryption: %s", exc)
        else:
            if not fits(keys, sealer.recipients):
                raise CryptoError(
                    f"the secret key in {enc.identity_file} does not open what is encrypted for "
                    "backup.encryption.recipients"
                )
    return sealer


# ----------------------------------------------------------------------------- the files of a run


def settle(run: Run, path: Path, entry: dict[str, Any]) -> None:
    """Bring a finished file to its place in the run, encrypted when that is configured."""
    sealer = run.sealer
    if sealer is None or entry["kind"] in _NOT_SECRET:
        target = run.path / path.name
        try:
            path.rename(target)
        except OSError:  # on another disk
            shutil.copyfile(path, target)
            target.chmod(0o600)
            fsync_path(target)
            path.unlink()
        return
    done = sealer.seal(path, run.path / f"{path.name}{SUFFIX}")
    path.unlink()
    _describe(run, entry, sealer, done)


def _describe(run: Run, entry: dict[str, Any], sealer: Sealer, done: Sealed) -> None:
    entry["plain"] = {
        "name": plain_name(done.path.name),
        "size": done.plain_size,
        "sha256": done.plain_sha256,
    }
    entry.update(name=done.path.name, size=done.size, sha256=done.sha256)
    run.data["encryption"] = {"format": "age", "recipients": sealer.names}


def _sha256_inside(path: Path) -> str:
    digest = hashlib.sha256()
    with open_file(path) as fh:
        while block := fh.read(1024 * 1024):
            digest.update(block)
    return digest.hexdigest()


def unsealed(run: Run) -> list[dict[str, Any]]:
    """Files of a run that could be encrypted, and are not."""
    return [
        entry
        for entry in run.files
        if not is_sealed(entry["name"]) and entry.get("kind") not in _NOT_SECRET
    ]


def leftovers(run: Run) -> list[Path]:
    """Readable files that were encrypted, but not deleted yet when something stopped that."""
    paths = [run.path / plain_name(e["name"]) for e in run.files if is_sealed(e["name"])]
    return [path for path in paths if path.exists()]


def seal_run(run: Run, sealer: Sealer) -> int:
    """Encrypt a finished backup where it is. Returns the number of files.

    It can be interrupted at any moment: a plain file is deleted only when the manifest names the
    encrypted one, and what is left over then goes the next time.
    """
    for path in leftovers(run):
        path.unlink()
    todo = unsealed(run)
    for entry in todo:
        path = run.path / entry["name"]
        done = sealer.seal(path, path.with_name(f"{path.name}{SUFFIX}"))
        if done.plain_sha256 != entry.get("sha256"):
            done.path.unlink()
            raise CryptoError(
                f"{entry['name']}: checksum does not match (file changed or corrupted); it was "
                "left as it is"
            )
        if sealer.readable and _sha256_inside(done.path) != done.plain_sha256:
            done.path.unlink()
            raise CryptoError(f"{entry['name']}: it could not be read back; it was left as it is")
        _describe(run, entry, sealer, done)
        run.save()
        fsync_path(run.path)
        path.unlink()
    return len(todo)


def sealed_files(run: Run) -> list[Path]:
    return [run.path / entry["name"] for entry in run.files if is_sealed(entry["name"])]


def need_key_for(run: Run) -> None:
    """Raises NoKey when the files of this run cannot be opened here."""
    try:
        need_key(sealed_files(run)[:1])
    except FileNotFoundError:  # which is for others to find out
        pass


# ----------------------------------------------------------------------------- readable for a while


def work_folder(sealer: Sealer | None, run_id: str) -> Path | None:
    """Where the files of a new run are written before they are encrypted. None: in the run."""
    if sealer is None or sealer.work_dir is None:
        return None
    sealer.work_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    remove_leftovers(sealer.work_dir)
    return Path(tempfile.mkdtemp(prefix=f"{_PLAIN}{run_id}-", dir=sealer.work_dir))


def remove_leftovers(folder: Path) -> None:
    """Readable files of a process that was killed."""
    for path in folder.glob(f"{_PLAIN}*"):
        try:
            newest = max(p.stat().st_mtime for p in (path, *path.rglob("*")))
        except OSError:  # it is just being deleted
            continue
        if time.time() - newest > _STALE:
            shutil.rmtree(path, ignore_errors=True)


def forget_plain(run: Run) -> None:
    """Delete what a killed backup has left unencrypted. The caller holds the storage lock."""
    for path in run.path.rglob("*"):
        if path.is_file() and not is_sealed(path) and path.name != "manifest.json":
            path.unlink(missing_ok=True)


@contextmanager
def plain_copy(path: Path) -> Iterator[Path]:
    """The file itself, or a readable copy, for programs that have to jump around in it."""
    if not is_sealed(path):
        yield path
        return
    where = settings.work_dir or path.resolve().parent.parent
    if not os.access(where, os.W_OK):
        where = Path(tempfile.gettempdir())
    remove_leftovers(where)
    folder = Path(tempfile.mkdtemp(prefix=_PLAIN, dir=where))
    try:
        plain = folder / plain_name(path.name)
        with open_file(path) as source, plain.open("wb") as out:
            shutil.copyfileobj(source, out, 1024 * 1024)
        yield plain
    finally:
        shutil.rmtree(folder, ignore_errors=True)


# ----------------------------------------------------------------------------- facts about logs

_known: dict[Path, tuple[tuple[int, int], dict[str, dict[str, Any]]]] = {}


@contextmanager
def _facts_locked(folder: Path) -> Iterator[Path]:
    """The receiver adds to the file while a clean-up takes lines out of it."""
    with (folder / f".{FACTS}.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield folder / FACTS


def facts(path: Path) -> dict[str, Any]:
    """What was written down about an encrypted file: sha256, length and so on. May be empty."""
    folder = path.parent
    try:
        status = (folder / FACTS).stat()
    except OSError:
        return {}
    version = (status.st_mtime_ns, status.st_size)
    if folder not in _known or _known[folder][0] != version:
        _known[folder] = (version, _read_facts(folder / FACTS))
    return _known[folder][1].get(path.name, {})


def _read_facts(path: Path) -> dict[str, dict[str, Any]]:
    found: dict[str, dict[str, Any]] = {}
    for line in path.read_text().splitlines():
        try:
            entry = json.loads(line)
            found[entry["name"]] = entry
        except (ValueError, KeyError, TypeError):  # cut off by a crash; the next one is whole
            continue
    return found


def add_facts(folder: Path, name: str, **news: Any) -> None:
    with _facts_locked(folder) as path:
        line = json.dumps({"name": name, **news}) + "\n"
        with path.open("a+b") as fh:
            if fh.tell():
                fh.seek(-1, os.SEEK_END)
                if fh.read(1) != b"\n":
                    line = "\n" + line
            fh.write(line.encode())
            fh.flush()
            os.fsync(fh.fileno())


def drop_facts(folder: Path, names: Iterable[str]) -> None:
    gone = set(names)
    if not (folder / FACTS).exists() or not gone:
        return
    with _facts_locked(folder) as path:
        kept = [entry for name, entry in _read_facts(path).items() if name not in gone]
        temporary = folder / f".tmp-{FACTS}"
        temporary.write_text("".join(json.dumps(entry) + "\n" for entry in kept))
        fsync_path(temporary)
        temporary.rename(path)


def only_facts(folder: Path) -> bool:
    """Whether nothing is left there that the facts could be about."""
    return all(path.name in (FACTS, f".{FACTS}.lock") for path in folder.iterdir())


def seal_log_file(sealer: Sealer, source: Path, target: Path, **known: Any) -> Path:
    """Encrypt a finished file of a log, and write down what will be needed without the key."""
    hidden = target.with_name(f".tmp-{target.name}.new")
    done = sealer.seal(source, hidden)
    add_facts(target.parent, target.name, sha256=done.sha256, **known)
    hidden.rename(target)
    fsync_path(target.parent)
    return target


def changed_since(path: Path) -> bool | None:
    """Compare an encrypted file with its checksum, which takes no key. None: there is none."""
    expected = facts(path).get("sha256")
    if not expected:
        return None
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while block := fh.read(4 * 1024 * 1024):
            digest.update(block)
    return digest.hexdigest() != expected
