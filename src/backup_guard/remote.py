"""An off-site copy of every good backup in S3-compatible storage.

    <prefix>/2026-12-15T020000Z/shop.dump.age        each file, encrypted when configured
    <prefix>/2026-12-15T020000Z/run-manifest.json.age    the run's full manifest
    <prefix>/2026-12-15T020000Z/manifest.json        uploaded last: the run is complete

A folder without manifest.json is an unfinished upload and never counts as a backup. The
plain manifest.json holds only what listing and clean-up need: sizes, checksums and dates.

Files that are encrypted already on this disk go there as they are, under the same names. Then
everything else is encrypted for the same keys.

With physical.wal, the WAL archive is there as well:

    <prefix>/wal/<system identifier>/000000010000000000000005.gz.age
    <prefix>/wal/<system identifier>/000000010000000000000006.gz.partial.age    replaced as it grows

With binlog, so are the pieces of the binary log:

    <prefix>/binlog/<server>/20261225T140500Z/binlog.000012.000000000004.gz.age
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import shutil
import tempfile
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from . import __version__
from .binlog import (
    BINLOG_DIR,
    FIRST,
    BinlogError,
    Mark,
    Piece,
    Series,
    all_series,
    check_piece,
    is_piece,
    needed_from,
    piece_name,
    run_mark,
)
from .binlog import archive_folder as binlog_folder
from .config import Config, RemoteConfig
from .crypto import (
    SUFFIX,
    decrypt_file,
    encrypt_file,
    is_sealed,
    keyring,
    load_identities,
    parse_recipients,
    plain_name,
)
from .durations import human_size
from .manifest import (
    MANIFEST,
    PARTIAL_SUFFIX,
    Run,
    ancestors,
    is_good,
    is_intact,
    is_plain_name,
    iso,
    link_chains,
    load_state,
    parse_run_id,
    save_state,
    sha256_file,
    utcnow,
    write_json_atomic,
)
from .retention import PrunePlan, plan_prune, restore_failed
from .sealed import add_facts, prepare, sealed_files
from .secrets import mask
from .verify import file_problem, verify_run
from .wal import (
    INCOMING,
    WAL_DIR,
    Archive,
    BackupEnd,
    WalError,
    archive_folder,
    backup_end,
    check_segment,
    is_wal_file,
)

log = logging.getLogger(__name__)

RUN_MANIFEST = "run-manifest.json"
REMOTE_SCHEMA = 1
UNFINISHED_AGE = timedelta(days=7)
_UPLOAD_PREFIX = ".upload-"


class RemoteError(Exception):
    """The off-site storage refused something or returned something wrong."""


def _is_run_id(text: object) -> bool:
    try:
        parse_run_id(str(text))
    except ValueError:
        return False
    return True


def source_id(source_key: str) -> str:
    """Names the backed-up server in the bucket without telling its address."""
    return "server-" + hashlib.sha256(source_key.encode()).hexdigest()[:12]


def connect(cfg: RemoteConfig):
    try:
        import boto3
        from botocore.config import Config as BotoConfig
    except ImportError as exc:
        raise RemoteError(
            "S3 storage needs the boto3 package: pip install 'backup-guard[s3]'"
        ) from exc
    keys: dict[str, str] = {}
    for argument, name in (
        ("aws_access_key_id", cfg.access_key_env),
        ("aws_secret_access_key", cfg.secret_key_env),
        ("aws_session_token", cfg.session_token_env),
    ):
        if name:
            if not os.environ.get(name):
                raise RemoteError(f"variable {name} is not set")
            keys[argument] = os.environ[name]
    style = "path" if cfg.path_style else "auto"
    return boto3.session.Session(**keys, region_name=cfg.region).client(
        "s3",
        endpoint_url=cfg.endpoint_url,
        verify=str(cfg.ca_bundle) if cfg.ca_bundle else None,
        config=BotoConfig(
            s3={"addressing_style": style},
            retries={"max_attempts": 5, "mode": "standard"},
            connect_timeout=20,
            read_timeout=120,
            # Older S3-compatible servers reject the checksums that newer boto3 adds by itself.
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )


def _keys(identity_file: Path | None) -> list[Any]:
    return load_identities(identity_file) if identity_file else keyring.keys()


@dataclass
class Listing:
    runs: list[Run] = field(default_factory=list)  # complete ones, oldest first
    keys: dict[str, dict[str, int]] = field(default_factory=dict)  # run id -> {key: size}
    unfinished: dict[str, datetime] = field(default_factory=dict)  # run id -> newest object

    @property
    def total_bytes(self) -> int:
        return sum(sum(self.keys[r.run_id].values()) for r in self.runs)


class RemoteStore:
    def __init__(self, cfg: Config) -> None:
        if cfg.remote is None:
            raise RemoteError("remote is not configured")
        self.cfg = cfg
        self.remote = cfg.remote
        self.encryption = cfg.offsite_encryption
        prepare(cfg)
        self.client = connect(cfg.remote)
        self.bucket = cfg.remote.bucket
        self.prefix = cfg.remote.prefix.strip("/")
        self.source = source_id(cfg.source.key)

    # ------------------------------------------------------------------ helpers

    def _key(self, run_id: str, name: str) -> str:
        return "/".join(part for part in (self.prefix, run_id, name) if part)

    def describe(self) -> str:
        return f"s3://{self.bucket}/{self.prefix}".rstrip("/")

    def _call(self, what: str, func, *args, **kwargs):
        from boto3.exceptions import Boto3Error
        from botocore.exceptions import BotoCoreError, ClientError

        try:
            return func(*args, **kwargs)
        except (BotoCoreError, ClientError, Boto3Error) as exc:
            raise RemoteError(f"{what}: {mask(str(exc))}") from exc

    def _objects(self, below: str = "") -> Iterator[dict[str, Any]]:
        start = (f"{self.prefix}/" if self.prefix else "") + below
        token: dict[str, str] = {}
        while True:
            page = self._call(
                f"cannot list {self.describe()}",
                self.client.list_objects_v2,
                Bucket=self.bucket,
                Prefix=start,
                **token,
            )
            yield from page.get("Contents", [])
            if not page.get("IsTruncated"):
                return
            token = {"ContinuationToken": page["NextContinuationToken"]}

    def _read_manifest(self, run_id: str) -> dict[str, Any]:
        def read() -> bytes:
            key = self._key(run_id, MANIFEST)
            return self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read()

        raw = self._call(f"cannot read the manifest of {run_id}", read)
        try:
            data = json.loads(raw)
            files = data["files"]
            if data["run_id"] != run_id or not files:
                raise ValueError("wrong run id or no files")
            if not all(is_plain_name(f["name"]) and is_plain_name(f["plain"]) for f in files):
                raise ValueError("unsafe file name")
        except (ValueError, KeyError, TypeError) as exc:
            raise RemoteError(f"the off-site manifest of {run_id} is not valid: {exc}") from exc
        return data

    # ------------------------------------------------------------------ listing

    def list(self, all_sources: bool = False) -> Listing:
        """What is off-site. A run with a missing or short file is marked as not good."""
        listing = Listing()
        newest: dict[str, datetime] = {}
        start = f"{self.prefix}/" if self.prefix else ""
        for item in self._objects():
            run_id, _, name = item["Key"].removeprefix(start).partition("/")
            try:
                parse_run_id(run_id)
            except ValueError:
                continue  # not ours; leave it alone
            if not is_plain_name(name):
                continue
            listing.keys.setdefault(run_id, {})[item["Key"]] = item["Size"]
            newest[run_id] = max(newest.get(run_id, item["LastModified"]), item["LastModified"])

        for run_id, keys in sorted(listing.keys.items()):
            if self._key(run_id, MANIFEST) not in keys:
                listing.unfinished[run_id] = newest[run_id]
                continue
            try:
                data = self._read_manifest(run_id)
            except RemoteError as exc:
                log.warning("%s", exc)
                data = {"run_id": run_id, "status": "unreadable", "errors": [str(exc)]}
            run = Run(path=Path(run_id), data=data)
            if not all_sources and run.data.get("source") not in (self.source, None):
                continue
            wrong = [
                f["name"] for f in run.files if keys.get(self._key(run_id, f["name"])) != f["size"]
            ]
            if wrong:
                text = f"missing or wrong size off-site: {', '.join(wrong)}"
                run.data["verify"] = {"ok": False, "problems": [text]}
            listing.runs.append(run)
        link_chains(listing.runs)
        return listing

    # ------------------------------------------------------------------ upload

    def _put(self, path: Path, key: str, storage_class: bool = True) -> None:
        extra: dict[str, str] = {}
        if self.remote.checksums:
            extra["ChecksumAlgorithm"] = "SHA256"  # the server checks what it received
        if self.remote.sse:
            extra["ServerSideEncryption"] = self.remote.sse
            if self.remote.sse_kms_key_id:
                extra["SSEKMSKeyId"] = self.remote.sse_kms_key_id
        if self.remote.storage_class and storage_class:
            extra["StorageClass"] = self.remote.storage_class
        what = f"upload of {path.name} failed"
        self._call(what, self.client.upload_file, str(path), self.bucket, key, ExtraArgs=extra)
        head = self._call(what, self.client.head_object, Bucket=self.bucket, Key=key)
        if head["ContentLength"] != path.stat().st_size:
            raise RemoteError(
                f"{what}: {head['ContentLength']} bytes arrived of {path.stat().st_size}"
            )

    def push(self, run: Run) -> dict[str, Any]:
        """Copy one good run off-site. Refuses files that no longer match their checksum."""
        if not is_good(run):
            raise RemoteError(f"run {run.run_id} is not good; it was not copied off-site")
        self._refuse_to_overwrite(run.run_id)
        enc = self.encryption
        recipients = parse_recipients(enc.all_recipients()) if enc else None
        started = utcnow()
        files: list[dict[str, Any]] = []
        temp = Path(tempfile.mkdtemp(prefix=_UPLOAD_PREFIX, dir=self.cfg.backup.storage))
        try:
            write_json_atomic(temp / RUN_MANIFEST, run.data)
            queue = [(run.path / f["name"], f["sha256"]) for f in run.files]
            queue.append((temp / RUN_MANIFEST, sha256_file(temp / RUN_MANIFEST)))
            for path, expected in queue:
                files.append(self._push_file(run, path, expected, temp, recipients))
            public = {
                "schema": REMOTE_SCHEMA,
                "tool_version": __version__,
                "run_id": run.run_id,
                "type": run.type,
                "source": self.source,
                "status": run.status,
                "started_at": iso(run.started_at),
                "finished_at": iso(run.finished_at),
                "uploaded_at": iso(utcnow()),
                "encryption": "age" if recipients else None,
                "files": files,
            }
            if run.data.get("wal"):  # tells the clean-up which WAL this backup needs
                public["wal"] = run.data["wal"]
            if run.parent_id:
                public["incremental_of"] = run.parent_id
            write_json_atomic(temp / MANIFEST, public)
            self._put(temp / MANIFEST, self._key(run.run_id, MANIFEST), storage_class=False)
        finally:
            shutil.rmtree(temp, ignore_errors=True)
        info = {
            "run_id": run.run_id,
            "backup_started_at": iso(run.started_at),
            "uploaded_at": iso(utcnow()),
            "duration_s": round((utcnow() - started).total_seconds(), 1),
            "size": sum(f["size"] for f in files),
            "encrypted": bool(recipients),
        }
        run.data["remote"] = info
        run.save()
        save_state(self.cfg.backup.storage, run.source_key, f"remote.{run.type}", info)
        log.info(
            "copied %s to %s (%s%s)",
            run.run_id,
            self.describe(),
            human_size(info["size"]),
            ", encrypted" if recipients else "",
        )
        return info

    def _refuse_to_overwrite(self, run_id: str) -> None:
        """Two servers may share a prefix and start a backup in the same second."""
        wanted = self._key(run_id, MANIFEST)
        start = {"Bucket": self.bucket, "Prefix": wanted, "MaxKeys": 1}
        page = self._call("cannot look off-site", self.client.list_objects_v2, **start)
        if any(item["Key"] == wanted for item in page.get("Contents", [])):
            if self._read_manifest(run_id).get("source") != self.source:
                raise RemoteError(
                    f"{run_id} off-site belongs to another server; use another prefix"
                )

    def _push_file(
        self, run: Run, path: Path, expected: str, temp: Path, recipients: list | None
    ) -> dict[str, Any]:
        changed = f"{path.name} does not match its checksum; it was not copied off-site"
        encrypting = recipients and not is_sealed(path)
        if encrypting:
            upload = temp / f"{path.name}{SUFFIX}"
            if encrypt_file(path, upload, recipients) != expected:
                raise RemoteError(changed)
        else:
            upload = path
            entry = {"name": path.name, "size": path.stat().st_size, "sha256": expected}
            if file_problem(Run(path=path.parent), entry):
                raise RemoteError(changed)
        self._put(upload, self._key(run.run_id, upload.name))
        result = {
            "name": upload.name,
            "plain": path.name,
            "size": upload.stat().st_size,
            "sha256": sha256_file(upload) if encrypting else expected,
        }
        if encrypting:
            upload.unlink()
        return result

    def pending(self, runs: list[Run], listing: Listing, only: str | None = None) -> list[Run]:
        """Good local runs that are not off-site yet, newest first, or what one run needs.

        Whatever a run builds on goes before it.
        """
        there = {r.run_id for r in listing.runs if is_intact(r)}
        queue: list[Run] = []
        for run in reversed(runs):
            chain = [*ancestors(run, runs), run]
            if (only and run.run_id != only) or not is_good(run):
                continue
            if any(restore_failed(r) for r in chain):
                continue
            queue += [r for r in chain if r.run_id not in there and r not in queue]
        return queue

    # ------------------------------------------------------------------ download

    def _download(self, run_id: str, entry: dict[str, Any], target: Path) -> None:
        """Fetch one object, checking size and checksum while it arrives."""
        name = entry["name"]

        def read() -> tuple[int, str]:
            digest, size = hashlib.sha256(), 0
            key = self._key(run_id, name)
            body = self.client.get_object(Bucket=self.bucket, Key=key)["Body"]
            with target.open("wb") as out:
                for block in body.iter_chunks(1024 * 1024):
                    out.write(block)
                    digest.update(block)
                    size += len(block)
            return size, digest.hexdigest()

        if self._call(f"download of {name} failed", read) != (entry["size"], entry["sha256"]):
            raise RemoteError(f"{name}: what came back does not match its checksum")

    def fetch(self, run_id: str, into: Path, identity_file: Path | None = None) -> Run:
        """Download a run, decrypt it and verify it, and before it whatever it builds on.

        The result looks like the local run did, so what was encrypted there still is.
        """
        keyring.use(identity_file)
        if (into / run_id).exists():
            raise RemoteError(f"{into / run_id} already exists")
        manifests = {run_id: self._read_manifest(run_id)}
        while parent := manifests[run_id].get("incremental_of"):
            # Run ids sort by time, so this ends.
            if not _is_run_id(parent) or parent >= run_id:
                raise RemoteError(f"the off-site manifest of {run_id} is not valid: {parent!r}")
            run_id = parent
            manifests[run_id] = self._read_manifest(run_id)
        for wanted, data in reversed(manifests.items()):
            if len(manifests) > 1 and (into / wanted).exists():  # from an earlier fetch
                run = Run.load(into / wanted)
                if not verify_run(run)["ok"]:
                    raise RemoteError(f"{into / wanted} already exists, and it is damaged")
                continue
            run = self._fetch_one(wanted, data, into, identity_file)
        return run

    def _fetch_one(
        self, run_id: str, data: dict[str, Any], into: Path, identity_file: Path | None
    ) -> Run:
        final = into / run_id
        identities = None
        if data.get("encryption"):
            identities = _keys(identity_file)
        into.mkdir(mode=0o700, parents=True, exist_ok=True)
        need = sum(int(f["size"]) for f in data["files"]) + 2 * max(
            int(f["size"]) for f in data["files"]
        )
        if shutil.disk_usage(into).free < need:
            raise RemoteError(f"fetching {run_id} needs about {human_size(need)} in {into}")
        partial = into / f"{run_id}{PARTIAL_SUFFIX}"
        shutil.rmtree(partial, ignore_errors=True)
        partial.mkdir(mode=0o700)
        try:
            for entry in data["files"]:
                plain = partial / entry["plain"]
                if identities and entry["name"] != entry["plain"]:
                    sealed = partial / f"{entry['plain']}.sealed"
                    self._download(run_id, entry, sealed)
                    decrypt_file(sealed, plain, identities)
                    sealed.unlink()
                else:
                    self._download(run_id, entry, plain)
            (partial / RUN_MANIFEST).rename(partial / MANIFEST)
            partial.rename(final)
        except BaseException:
            shutil.rmtree(partial, ignore_errors=True)
            raise
        run = Run.load(final)
        if run.data.get("run_id") != run_id:
            raise RemoteError(f"the manifest inside {run_id} belongs to another run")
        result = verify_run(run)
        if not result["ok"]:
            raise RemoteError(f"{run_id} was fetched but is damaged: {result['problems'][0]}")
        return run

    def check_contents(self, run: Run) -> list[str]:
        """Download every file of an off-site run and compare checksums; keeps nothing."""
        problems = []
        for entry in run.files:
            try:
                self._download(run.run_id, entry, Path(os.devnull))
            except RemoteError as exc:
                problems.append(str(exc))
        return problems

    # ------------------------------------------------------------------ clean-up

    def plan(self, listing: Listing, now: datetime) -> PrunePlan:
        mine = [r for r in listing.runs if r.data.get("source") == self.source]
        for run in mine:  # plan_prune groups by server, and all of these are the same one
            run.data.setdefault("type", "logical")
        return plan_prune(mine, self.remote_retention, now)

    def remote_retention(self, kind: str):
        own = self.remote.physical_retention if kind == "physical" else self.remote.retention
        return own or self.cfg.retention_for(kind)

    def delete(self, run_id: str, listing: Listing) -> None:
        """The manifest goes first: a deletion that stops halfway leaves no complete-looking run."""
        keys = sorted(listing.keys[run_id], key=lambda k: not k.endswith(f"/{MANIFEST}"))
        for key in keys:
            self._call(
                f"cannot delete {key} (set remote.prune to false if this is on purpose)",
                self.client.delete_object,
                Bucket=self.bucket,
                Key=key,
            )

    def prune(self, listing: Listing, now: datetime, dry_run: bool = False):
        """Returns (deleted run ids, reason for pausing or None, errors)."""
        plan = self.plan(listing, now)
        deleted, errors = [], []
        doomed = [(r.run_id, why) for r, why in plan.delete]
        going = [r for r, _ in plan.delete]
        still_there: set[str] = set()
        if not plan.paused:
            doomed += [
                (run_id, "unfinished upload")
                for run_id, newest in listing.unfinished.items()
                if now - newest > UNFINISHED_AGE
            ]
        for run_id, why in doomed:
            if run_id in still_there:
                continue  # one that builds on it could not be deleted
            log.info("%s off-site %s (%s)", "would delete" if dry_run else "deleting", run_id, why)
            if not dry_run:
                try:
                    self.delete(run_id, listing)
                except RemoteError as exc:
                    errors.append(str(exc))
                    for run in going:
                        if run.run_id == run_id:
                            still_there |= {r.run_id for r in ancestors(run, going)}
                    continue
            deleted.append(run_id)
        return deleted, plan.paused, errors


class LogStore:
    """The off-site copy of what a server writes down between backups. One file at a time."""

    _TEMP = ".offsite-"
    _REFRESH = timedelta(hours=6)
    title: str
    root: str  # the folder in the bucket

    def __init__(self, cfg: Config, folder: Path) -> None:
        self.store = RemoteStore(cfg)
        self.folder = folder
        self.start = self.store._key(self.root, folder.name) + "/"
        enc = self.store.encryption
        self.recipients = parse_recipients(enc.all_recipients()) if enc else None
        self.keep_sealed = False  # what comes back stays encrypted, as the backup it belongs to
        for path in folder.glob(f"{self._TEMP}*"):  # of a process that was killed
            shutil.rmtree(path, ignore_errors=True)
        self.refresh()

    def refresh(self) -> None:
        """Ask the bucket what it has, and which backups there need it."""
        self.known = {
            name: (item["Key"], item["Size"])
            for item in self.store._objects(f"{self.root}/{self.folder.name}/")
            if self._is_ours(name := item["Key"].removeprefix(self.start).removesuffix(SUFFIX))
        }
        self._backups(self.store.list(all_sources=True).runs)
        self.refreshed_at = utcnow()

    def _is_ours(self, name: str) -> bool:
        raise NotImplementedError

    def _backups(self, runs: list[Run]) -> None:
        """Remember what the off-site backups need."""
        raise NotImplementedError

    def _check(self, name: str, path: Path) -> None:
        """Raise an error when a file that came back is not what its name says."""
        raise NotImplementedError

    def _push(self, name: str, path: Path, whole: bool = True) -> str | None:
        temp = Path(tempfile.mkdtemp(prefix=self._TEMP, dir=self.folder))
        try:
            upload = temp / path.name
            try:
                shutil.copyfile(path, upload)  # it may move, or grow, while it is copied
            except FileNotFoundError:
                return None
            if self.recipients and not is_sealed(path):
                sealed = temp / f"{path.name}{SUFFIX}"
                encrypt_file(upload, sealed, self.recipients)
                upload = sealed
            key = f"{self.start}{name}{SUFFIX if is_sealed(upload) else ''}"
            self.store._put(upload, key, storage_class=whole)
            self.known[name] = (key, upload.stat().st_size)
        finally:
            shutil.rmtree(temp, ignore_errors=True)
        log.debug("copied %s %s off-site", self.title, name)
        return name

    def _delete(self, name: str) -> None:
        key = self.known[name][0]
        self.store._call(
            f"cannot delete {key} (set remote.prune to false if this is on purpose)",
            self.store.client.delete_object,
            Bucket=self.store.bucket,
            Key=key,
        )
        del self.known[name]

    def _identities(self, identity_file: Path | None) -> list | None:
        if not any(is_sealed(key) for key, _ in self.known.values()):
            return None
        keyring.use(identity_file)
        return _keys(identity_file)

    def _here(self, name: str) -> Path | None:
        """Where a file is in this folder, encrypted or not."""
        path = self.folder / name
        places = (path, path.with_name(f"{path.name}{SUFFIX}"))
        return next((place for place in places if place.exists()), None)

    def _stays_sealed(self, name: str) -> bool:
        return self.keep_sealed and is_sealed(self.known[name][0])

    def _room_for(self, names: Iterable[str]) -> None:
        need = sum(self.known[name][1] for name in names)
        if shutil.disk_usage(self.folder).free < need:
            what = f"fetching the {self.title}"
            raise RemoteError(f"{what} may need {human_size(need)} in {self.folder}")

    def _fetch_one(self, name: str, identities: list | None) -> None:
        key, size = self.known[name]
        final = self.folder / name
        if stays := self._stays_sealed(name):
            final = final.with_name(f"{final.name}{SUFFIX}")
        final.parent.mkdir(mode=0o700, exist_ok=True)
        temp = final.with_name(f".tmp-{final.name}")
        what = f"download of {name} failed"

        def read() -> int:
            body = self.store.client.get_object(Bucket=self.store.bucket, Key=key)["Body"]
            with temp.open("wb") as out:
                for block in body.iter_chunks(1024 * 1024):
                    out.write(block)
                return out.tell()

        try:
            if self.store._call(what, read) != size:
                raise RemoteError(f"{what}: it is not complete")
            if is_sealed(key) and not stays:
                sealed = temp.with_name(f"{temp.name}{SUFFIX}")
                temp.rename(sealed)
                decrypt_file(sealed, temp, identities)
                sealed.unlink()
            temp.rename(final)
            self._check(name, final)
        finally:
            temp.unlink(missing_ok=True)
            temp.with_name(f"{temp.name}{SUFFIX}").unlink(missing_ok=True)


class WalStore(LogStore):
    """The off-site copy of the WAL archive of one cluster."""

    title = "WAL"
    root = WAL_DIR

    def __init__(self, cfg: Config, folder: Path) -> None:
        self._partial_sent: tuple[str, int, datetime] | None = None
        super().__init__(cfg, folder)

    def _is_ours(self, name: str) -> bool:
        return is_wal_file(name)

    def _backups(self, runs: list[Run]) -> None:
        ends = self._ends(runs)
        self.floor = None if None in ends or not ends else min(e.start_lsn for e in ends)

    def _ends(self, runs: list[Run]) -> list[BackupEnd | None]:
        """Where the off-site backups of this cluster begin. None for one that does not say."""
        ends: list[BackupEnd | None] = []
        for run in runs:
            if run.status == "unreadable":
                ends.append(None)
            elif run.type == "physical":
                end = backup_end(run)
                if end is None or end.system_id == self.folder.name:
                    ends.append(end)
        return ends

    # -- up

    def push_next(self, partial_every: timedelta) -> str | None:
        """Copy the oldest file that is not off-site yet. Returns its name, None if all are."""
        if utcnow() - self.refreshed_at > self._REFRESH:
            self.refresh()
        archive = Archive(self.folder)
        for name, path in archive.history_files().items():
            if path.name not in self.known and name not in self.known:
                return self._push(path.name, path)
        floor = self.floor // archive.size if self.floor is not None else 0
        for key, path in sorted(archive.files.items(), key=lambda item: item[0][1:]):
            # WAL that no off-site backup needs would only be deleted there again.
            name = plain_name(path.name)
            if name not in self.known and archive.number(key) >= floor:
                sent = self._push(name, path)
                self._forget_partial(f"{name}.partial")
                return sent
        growing = [p for p in archive.partials.values() if p.parent.name == INCOMING]
        for path in growing[-1:]:
            try:
                size = path.stat().st_size
            except FileNotFoundError:  # it was finished just now
                return None
            last = self._partial_sent
            same_file = last and last[0] == path.name
            if same_file and (last[1] == size or utcnow() - last[2] < partial_every):
                return None
            self._push(path.name, path, whole=False)
            self._partial_sent = (path.name, size, utcnow())
            return path.name
        return None

    def _forget_partial(self, name: str) -> None:
        if name in self.known and self.store.remote.prune:
            self._delete(name)

    # -- down

    def fetch(self, end: BackupEnd, identity_file: Path | None = None) -> int:
        """Bring back all WAL that a backup can use. Returns the number of files."""
        identities = self._identities(identity_file)
        self._room_for(self.known)
        count, size = 0, 0
        for name in sorted(self.known):
            if self._here(name):
                continue
            if "history" not in name:
                size = size or self._segment_size(name, identities)
                number = int(name[8:16], 16) * (2**32 // size) + int(name[16:24], 16)
                if number < end.end_lsn // size:
                    continue
            self._fetch_one(name, identities)
            count += 1
        return count

    def _segment_size(self, name: str, identities: list | None) -> int:
        """Look into one file; the numbers in the names depend on it."""
        self._fetch_one(name, identities)
        return Archive(self.folder).size

    def _stays_sealed(self, name: str) -> bool:
        return "history" not in name and super()._stays_sealed(name)

    def _check(self, name: str, path: Path) -> None:
        if name.endswith(".gz") and "history" not in name:
            try:
                length = check_segment(path, self.folder.name)
            except WalError as exc:
                path.unlink()
                raise RemoteError(f"off-site WAL {exc}") from exc
            if is_sealed(path):
                add_facts(path.parent, path.name, sha256=sha256_file(path), length=length)

    # -- clean-up

    def prune(self, runs: list[Run], size: int, dry_run: bool = False) -> int:
        """Delete WAL from before the oldest off-site backup. Returns the number of files."""
        ends = self._ends(runs)
        if not ends or None in ends:
            return 0
        floor = min(e.start_lsn for e in ends if e) // size
        count = 0
        for name in sorted(self.known):
            if "history" in name:
                continue
            if int(name[8:16], 16) * (2**32 // size) + int(name[16:24], 16) < floor:
                if not dry_run:
                    self._delete(name)
                count += 1
        return count


class BinlogStore(LogStore):
    """The off-site copy of the binary log of one server."""

    title = "binary log"
    root = BINLOG_DIR

    def _is_ours(self, name: str) -> bool:
        return is_piece(name)

    def _backups(self, runs: list[Run]) -> None:
        """The oldest backup off-site: what came before it would only be deleted there again."""
        marks, reason = needed_from(self.folder, runs)
        self.floor = None if reason else min(marks)

    @staticmethod
    def _place(name: str) -> tuple[str, int]:
        series, _, piece = name.partition("/")
        return series, Piece.of(Path(piece)).number

    # -- up

    def push_next(self) -> str | None:
        """Copy the oldest piece that is not off-site yet. Returns its name, None if all are."""
        if utcnow() - self.refreshed_at > self._REFRESH:
            self.refresh()
        for series in all_series(self.folder):
            for piece in series.pieces:
                name = f"{series.name}/{plain_name(piece.path.name)}"
                if not piece.packed or name in self.known:
                    continue
                if self.floor is None or self._place(name) >= self.floor:
                    return self._push(name, piece.path)
        return None

    # -- down

    def fetch(self, mark: Mark, identity_file: Path | None = None) -> int:
        """Bring back all of the log that a backup can use. Returns the number of pieces."""
        identities = self._identities(identity_file)
        number = mark.position.number
        first = f"/{piece_name(mark.position.file, FIRST)}"
        # The same file name comes back when a log begins anew, so there may be several.
        for name in sorted((n for n in self.known if n.endswith(first)), reverse=True):
            if not self._here(name):
                self._fetch_one(name, identities)
            series = Series((self.folder / name).parent)
            if series.created(number) == mark.created:
                break
            self._here(name).unlink()
        else:
            raise RemoteError(f"{mark.position.file} of this server is not off-site")
        wanted = [
            name
            for name in sorted(self.known)
            if name.startswith(f"{series.name}/")
            and self._place(name)[1] >= number
            and not self._here(name)
        ]
        self._room_for(wanted)
        for name in wanted:
            self._fetch_one(name, identities)
        return len(wanted) + 1

    def _check(self, name: str, path: Path) -> None:
        try:
            check_piece(path)
        except BinlogError as exc:
            path.unlink()
            raise RemoteError(f"off-site binary log {exc}") from exc
        if is_sealed(path):
            add_facts(path.parent, path.name, sha256=sha256_file(path), **Piece.of(path).look())

    # -- clean-up

    def prune(self, runs: list[Run], dry_run: bool = False) -> int:
        """Delete what is older than the oldest off-site backup. Returns the number of pieces."""
        self._backups(runs)
        old = [n for n in sorted(self.known) if self.floor and self._place(n) < self.floor]
        for name in old if not dry_run else []:
            self._delete(name)
        return len(old)


def fetch_wal(cfg: Config, run: Run, identity_file: Path | None = None) -> tuple[int, Path]:
    """Bring back the WAL after a fetched backup, to where restore-cluster looks for it."""
    end = backup_end(run)
    if end is None:
        raise WalError(f"backup {run.run_id} does not say where it ends in the WAL")
    folder = archive_folder(run.path.parent, end.system_id)
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    store = WalStore(cfg, folder)
    store.keep_sealed = bool(sealed_files(run))
    if not store.known:
        raise RemoteError(f"there is no WAL of this cluster in {store.store.describe()}")
    return store.fetch(end, identity_file), folder


def fetch_binlog(cfg: Config, run: Run, identity_file: Path | None = None) -> tuple[int, Path]:
    """Bring back the binary log after a fetched backup, to where restore-server looks for it."""
    mark = run_mark(run)
    if mark is None:
        raise BinlogError(f"backup {run.run_id} does not say where it is in the binary log")
    folder = binlog_folder(run.path.parent, mark.server)
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    store = BinlogStore(cfg, folder)
    store.keep_sealed = bool(sealed_files(run))
    if not store.known:
        raise RemoteError(f"there is no binary log of this server in {store.store.describe()}")
    return store.fetch(mark, identity_file), folder


def remove_leftovers(storage: Path) -> None:
    """Temporary upload folders of a run that was killed. The caller holds the storage lock."""
    for path in storage.glob(f"{_UPLOAD_PREFIX}*"):
        if path.is_dir() and not path.is_symlink():
            shutil.rmtree(path, ignore_errors=True)


def last_upload(cfg: Config, kind: str) -> dict[str, Any] | None:
    return load_state(cfg.backup.storage, cfg.source.key, f"remote.{kind}")
