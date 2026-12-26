"""The checks behind `backup-guard doctor`."""

from __future__ import annotations

import os

from .backup import BackupError, check_free_space, prepare_storage
from .config import Config, ConfigError
from .crypto import CryptoError, is_exposed, load_identities, parse_recipients
from .cycle import not_encrypted
from .engine import Finding, engine_for
from .remote import RemoteError, RemoteStore
from .restore_test import RestoreTestError, scratch_server
from .sealed import sealer_for
from .secrets import mask


def _tools(cfg: Config) -> list[Finding]:
    return engine_for(cfg.source.engine).tool_findings(cfg)


def _source(cfg: Config) -> list[Finding]:
    return engine_for(cfg.source.engine).source_findings(cfg)


def _storage(cfg: Config) -> list[Finding]:
    storage = cfg.backup.storage
    try:
        prepare_storage(cfg)
        free = check_free_space(storage, cfg.backup.min_free_space_gb)
        if not os.access(storage, os.W_OK | os.X_OK):
            return [(False, f"storage {storage} is not writable for this user")]
    except (BackupError, OSError) as exc:
        return [(False, f"storage: {exc}")]
    found: list[Finding] = [(True, f"storage {storage} writable, {free:.1f} GB free")]
    if storage.stat().st_mode & 0o077:
        found.append((False, f"other users can look into {storage}; run: chmod 700 {storage}"))
    return found


def _encryption(cfg: Config) -> list[Finding]:
    enc = cfg.backup.encryption
    if not enc:
        return []
    try:
        sealer = sealer_for(cfg)
    except (CryptoError, ConfigError) as exc:
        return [(False, f"encryption: {exc}")]
    count = len(set(sealer.names))
    found: list[Finding] = [(True, f"local backups are encrypted for {count} key(s)")]
    if count == 1:
        text = "only one secret key opens the backups, and without it nobody can read them"
        found.append((True, f"{text} (consider a second one, kept elsewhere)"))
    if path := enc.identity_file:
        try:
            load_identities(path)
            found.append((True, f"the secret key in {path} opens them"))
            if is_exposed(path):
                found.append((False, f"other users can read the secret key {path}"))
            if path.resolve().is_relative_to(cfg.backup.storage.resolve()):
                found.append((False, f"the secret key {path} is kept with the backups it protects"))
        except CryptoError as exc:
            found.append((False, f"encryption: {exc}"))
    else:
        found.append((True, "no secret key here, so the contents of backups are never tested"))
    if left := not_encrypted(cfg):
        listed = ", ".join(left[:3]) + (" ..." if len(left) > 3 else "")
        found.append((False, f"not encrypted yet: {listed}; run: backup-guard encrypt"))
    return found


def _scratch(cfg: Config) -> list[Finding]:
    if not cfg.logical:
        return []
    if not cfg.restore_test or not cfg.restore_test.enabled:
        return [(True, "restore tests are off (consider turning them on)")]
    engine = engine_for(cfg.source.engine)
    try:
        target = scratch_server(cfg, engine)
        version, text = engine.version(target)
        source = engine.source(cfg.source)
        source_version, source_text = engine.version(source)
        found: list[Finding] = [
            (True, f"scratch server {target.describe()} is {engine.title} {text}")
        ]
        if version < source_version:
            older = f"the scratch server ({text}) is older than the source ({source_text})"
            found.append((False, f"{older}; restores may fail"))
        found += engine.scratch_findings(source, target)
        if cfg.binlog and cfg.recovery_test_every and "logical" in cfg.moment_kinds:
            found += _room_for_recovery(cfg)
        return found
    except Exception as exc:
        return [(False, mask(str(exc)).strip())]


def _room_for_recovery(cfg: Config) -> list[Finding]:
    """The recovery test uses the original names of the databases."""
    from .mysql_moment import user_databases
    from .mysql_recovery import MARKER
    from .mysql_recovery_test import scratch_for_recovery

    try:
        with scratch_for_recovery(cfg, engine_for(cfg.source.engine)).connect() as conn:
            there = [name for name in user_databases(conn) if name != MARKER]
    except RestoreTestError as exc:
        return [(False, str(exc))]
    if there:
        text = f"the scratch server has databases of its own ({', '.join(there[:3])})"
        return [(False, f"{text}, so recovery to an exact moment cannot be tested there")]
    return [(True, "the scratch server is free for the test of recovery to an exact moment")]


def _remote(cfg: Config) -> list[Finding]:
    if not cfg.remote:
        return [(True, "no off-site copy (consider configuring remote)")]
    found: list[Finding] = []
    try:
        store = RemoteStore(cfg)
        count = len(store.list().runs)
        found.append((True, f"off-site storage {store.describe()}: {count} backup(s)"))
    except RemoteError as exc:
        found.append((False, f"off-site storage: {exc}"))
    enc = cfg.offsite_encryption
    if not enc:
        found.append((True, "off-site copies are NOT encrypted (consider remote.encryption)"))
        return found
    try:
        keys = parse_recipients(enc.all_recipients())
        found.append((True, f"off-site copies are encrypted for {len(keys)} key(s)"))
        if enc is cfg.backup.encryption:  # it was looked at before
            pass
        elif enc.identity_file:
            load_identities(enc.identity_file)
            if is_exposed(enc.identity_file):
                found.append((False, f"other users can read the secret key {enc.identity_file}"))
    except (CryptoError, ConfigError) as exc:
        found.append((False, f"encryption: {exc}"))
    local = cfg.backup.encryption
    if cfg.remote.restore_test_every and not (enc.identity_file or (local and local.identity_file)):
        found.append((False, "remote.restore_test_every needs remote.encryption.identity_file"))
    return found


def examine(cfg: Config) -> list[Finding]:
    found: list[Finding] = []
    for name, look in (
        ("tools", _tools),
        ("source", _source),
        ("storage", _storage),
        ("encryption", _encryption),
        ("scratch server", _scratch),
        ("off-site", _remote),
    ):
        try:
            found += look(cfg)
        except Exception as exc:
            found.append((False, mask(f"{name}: {exc}").strip()))
    return found
