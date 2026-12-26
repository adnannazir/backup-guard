"""Encryption in the age format (https://age-encryption.org), for local backups and off-site copies.

Encrypting takes only the public key. Whoever holds the secret one can read everything, and without
it nobody can. The files are ordinary age files: `age --decrypt` opens them without this tool.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import os
import stat
import threading
from collections.abc import Iterable
from pathlib import Path
from typing import IO, Any

from .tools import ToolError

SUFFIX = ".age"
_CHUNK = 1024 * 1024


class CryptoError(ToolError):
    """A key is wrong or missing, or a file cannot be decrypted."""


class NoKey(CryptoError):
    """No secret key here opens the file. That says nothing about the file itself."""


class DamagedFile(CryptoError, EOFError):
    """An encrypted file was changed or cut off. As an EOFError, it is for those who unpack it
    what a damaged gzip file is."""


def _pyrage():
    try:
        import pyrage
        import pyrage.ssh
        import pyrage.x25519
    except ImportError as exc:
        raise CryptoError(
            "encryption needs the pyrage package: pip install 'backup-guard[encryption]'"
        ) from exc
    return pyrage


def parse_recipients(texts: list[str]) -> list[Any]:
    pyrage = _pyrage()
    recipients = []
    for text in texts:
        text = text.strip()
        if text.upper().startswith("AGE-SECRET-KEY-"):
            raise CryptoError(
                "a recipient is a secret key; use the public key (age1...) and keep the "
                "secret one somewhere else"
            )
        try:
            if text.startswith("ssh-"):
                recipients.append(pyrage.ssh.Recipient.from_str(text))
            else:
                recipients.append(pyrage.x25519.Recipient.from_str(text))
        except pyrage.RecipientError as exc:
            raise CryptoError(f"not a valid age or SSH public key: {text[:24]}...: {exc}") from None
    if not recipients:
        raise CryptoError("encryption is on but no recipients are given")
    return recipients


def load_identities(path: Path) -> list[Any]:
    pyrage = _pyrage()
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise CryptoError(f"cannot read the identity file {path}: {exc.strerror}") from None
    try:
        if b"PRIVATE KEY-----" in raw:
            return [pyrage.ssh.Identity.from_buffer(raw)]
        lines = [ln.strip() for ln in raw.decode().splitlines()]
        found = [pyrage.x25519.Identity.from_str(ln) for ln in lines if ln and ln[0] != "#"]
    except (pyrage.IdentityError, UnicodeDecodeError):
        raise CryptoError(f"{path} is not an age or SSH private key") from None
    if not found:
        raise CryptoError(f"{path} holds no key")
    return found


def generate_key(path: Path) -> str:
    """Write a new age secret key, readable for this user only. Returns the public key."""
    identity = _pyrage().x25519.Identity.generate()
    public = str(identity.to_public())
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        raise CryptoError(f"{path} already exists; it was not changed") from None
    with os.fdopen(fd, "w") as fh:
        fh.write(f"# public key: {public}\n{identity}\n")
    return public


def is_exposed(path: Path) -> bool:
    """True when other users of the machine can read the file."""
    return bool(path.stat().st_mode & (stat.S_IRGRP | stat.S_IROTH))


class HashingReader:
    """Reads a file and remembers the SHA-256 of what went through."""

    def __init__(self, fh: IO[bytes]) -> None:
        self._fh = fh
        self._digest = hashlib.sha256()

    def read(self, size: int = -1) -> bytes:
        block = self._fh.read(size)
        self._digest.update(block)
        return block

    def hexdigest(self) -> str:
        for _ in iter(lambda: self.read(_CHUNK), b""):  # in case the consumer stopped early
            pass
        return self._digest.hexdigest()


def encrypt_file(source: Path, target: Path | IO[bytes], recipients: list[Any]) -> str:
    """Encrypt a file. Returns the SHA-256 of the plain contents that were read."""
    pyrage = _pyrage()
    if isinstance(target, Path):
        with target.open("wb") as out:
            return encrypt_file(source, out, recipients)
    with source.open("rb") as raw:
        reader = HashingReader(raw)
        try:
            pyrage.encrypt_io(reader, target, recipients)
        except pyrage.EncryptError as exc:
            raise CryptoError(f"cannot encrypt {source.name}: {exc}") from exc
        return reader.hexdigest()


def decrypt_file(source: Path, target: Path, identities: list[Any]) -> None:
    pyrage = _pyrage()
    try:
        with source.open("rb") as raw, target.open("wb") as out:
            pyrage.decrypt_io(raw, out, identities)
    except (pyrage.DecryptError, OSError) as exc:  # a cut-off file comes back as an OSError
        target.unlink(missing_ok=True)
        raise _explained(source.name, exc) from exc


def _explained(name: str, exc: Exception) -> CryptoError:
    if "No matching keys" in str(exc):
        return NoKey(f"cannot decrypt {name}: the secret key does not fit, it needs another one")
    if isinstance(exc, OSError) and exc.errno is not None:  # the disk, and not the content
        return CryptoError(f"cannot read {name}: {exc.strerror}")
    return DamagedFile(f"cannot decrypt {name}: {exc}")


def fits(identities: list[Any], recipients: list[Any]) -> bool:
    """Whether one of these secret keys opens what is encrypted for these public keys."""
    pyrage = _pyrage()
    try:
        return pyrage.decrypt(pyrage.encrypt(b"backup-guard", recipients), identities) != b""
    except (pyrage.DecryptError, OSError):
        return False


# ----------------------------------------------------------------------------- the secret keys


class Keyring:
    """The files with secret keys that this process may use. They are read when they are needed."""

    def __init__(self) -> None:
        self._files: list[Path] = []

    def use(self, *files: Path | None) -> None:
        self._files += [f for f in files if f and f not in self._files]

    def clear(self) -> None:
        self._files = []

    def __bool__(self) -> bool:
        return bool(self._files)

    def keys(self) -> list[Any]:
        found, problems = [], []
        for path in self._files:
            try:
                found += load_identities(path)
            except CryptoError as exc:
                problems.append(str(exc))
        if not found:
            raise NoKey(
                "; ".join(problems)
                or "it is encrypted; give the secret key with --identity, or in "
                "backup.encryption.identity_file"
            )
        return found


keyring = Keyring()


# ----------------------------------------------------------------------------- reading


def is_sealed(path: Path | str) -> bool:
    return str(path).endswith(SUFFIX)


def plain_name(name: str) -> str:
    """The name that a file has without encryption."""
    return name.removesuffix(SUFFIX)


class SealedReader(io.RawIOBase):
    """The contents of an encrypted file, decrypted while they are read. Nothing goes to disk."""

    def __init__(self, path: Path, keys: list[Any] | None = None) -> None:
        super().__init__()
        self._name = path.name
        self._error: Exception | None = None
        source = path.open("rb")
        try:
            try:
                keys = keys or keyring.keys()
            except NoKey as exc:
                raise NoKey(f"cannot decrypt {path.name}: {exc}") from None
            self._read, write = os.pipe()
        except BaseException:
            source.close()
            raise
        args = (source, os.fdopen(write, "wb", _CHUNK), keys)
        self._thread = threading.Thread(target=self._work, args=args, daemon=True)
        self._thread.start()

    def _work(self, source: IO[bytes], out: IO[bytes], keys: list[Any]) -> None:
        try:
            with source, out:
                _pyrage().decrypt_io(source, out, keys)
        except Exception as exc:  # also when the reader has gone away, and then nobody asks
            self._error = exc

    def readable(self) -> bool:
        return True

    def fileno(self) -> int:
        """For a program that reads it to its end, or as far as it likes. See `complaint`."""
        return self._read

    def readinto(self, buffer: Any) -> int:
        count = os.readv(self._read, [buffer])
        if not count:
            self.check()
        return count

    def check(self) -> None:
        """Raise what went wrong, once the end has been reached."""
        self._thread.join()
        if self._error:
            raise _explained(self._name, self._error) from self._error

    def complaint(self) -> CryptoError | None:
        """What went wrong so far, when someone else has read it, perhaps not to its end."""
        self._thread.join(timeout=1)
        if self._thread.is_alive() or not self._error:
            return None
        return _explained(self._name, self._error)

    def close(self) -> None:
        if not self.closed:
            if hasattr(self, "_thread"):
                os.close(self._read)
                self._thread.join()
            super().close()


def open_file(path: Path) -> IO[bytes]:
    """Open a file of a backup for reading, whether it is encrypted or not."""
    if is_sealed(path):
        return io.BufferedReader(SealedReader(path), _CHUNK)
    return path.open("rb", buffering=_CHUNK)


class _Unpacked(gzip.GzipFile):
    """Closes the file below it as well."""

    def __init__(self, source: IO[bytes]) -> None:
        self._source = source
        super().__init__(fileobj=source, mode="rb")

    def close(self) -> None:
        try:
            super().close()
        finally:
            self._source.close()


def open_gzip(path: Path) -> IO[bytes]:
    """The same for one that is packed with gzip."""
    return _Unpacked(open_file(path))


def open_unpacked(path: Path) -> IO[bytes]:
    """The same for one that is packed or not, which its name tells."""
    return open_gzip(path) if plain_name(path.name).endswith(".gz") else open_file(path)


def need_key(paths: Iterable[Path]) -> None:
    """Make sure that these files can be opened. Raises NoKey, before any work is done."""
    for path in paths:
        if is_sealed(path):
            with open_file(path) as fh:
                try:
                    fh.read(1)
                except DamagedFile:  # which is for others to find out
                    pass
