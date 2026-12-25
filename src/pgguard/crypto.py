"""Encryption of the off-site copy in the age format (https://age-encryption.org).

Only the public key has to be on the backup server, so someone who breaks into it cannot
read the copies that already left. The files are ordinary age files: `age --decrypt` opens
them without this tool.
"""

from __future__ import annotations

import hashlib
import os
import stat
from pathlib import Path
from typing import IO, Any

_CHUNK = 1024 * 1024


class CryptoError(Exception):
    """A key is wrong or missing, or a file cannot be decrypted."""


def _pyrage():
    try:
        import pyrage
        import pyrage.ssh
        import pyrage.x25519
    except ImportError as exc:
        raise CryptoError(
            "encryption needs the pyrage package: pip install 'pgbackup-guard[encryption]'"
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


def encrypt_file(source: Path, target: Path, recipients: list[Any]) -> str:
    """Encrypt a file. Returns the SHA-256 of the plain contents that were read."""
    pyrage = _pyrage()
    with source.open("rb") as raw, target.open("wb") as out:
        reader = HashingReader(raw)
        try:
            pyrage.encrypt_io(reader, out, recipients)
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
        raise CryptoError(f"cannot decrypt {source.name}: {exc}") from exc
