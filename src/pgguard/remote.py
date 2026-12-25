"""An off-site copy of every good backup in S3-compatible storage.

    <prefix>/2026-12-15T020000Z/shop.dump.age        each file, encrypted when configured
    <prefix>/2026-12-15T020000Z/run-manifest.json.age    the run's full manifest
    <prefix>/2026-12-15T020000Z/manifest.json        uploaded last: the run is complete

A folder without manifest.json is an unfinished upload and never counts as a backup. The
plain manifest.json holds only what listing and clean-up need: sizes, checksums and dates.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import shutil
import tempfile
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from . import __version__
from .config import Config, RemoteConfig
from .crypto import CryptoError, decrypt_file, encrypt_file, load_identities, parse_recipients
from .durations import human_size
from .manifest import (
    MANIFEST,
    PARTIAL_SUFFIX,
    Run,
    is_good,
    is_plain_name,
    iso,
    load_state,
    parse_run_id,
    save_state,
    sha256_file,
    utcnow,
    write_json_atomic,
)
from .retention import PrunePlan, plan_prune, restore_failed
from .secrets import mask
from .verify import file_problem, verify_run

log = logging.getLogger(__name__)

RUN_MANIFEST = "run-manifest.json"
REMOTE_SCHEMA = 1
UNFINISHED_AGE = timedelta(days=7)
_UPLOAD_PREFIX = ".upload-"


class RemoteError(Exception):
    """The off-site storage refused something or returned something wrong."""


def source_id(source_key: str) -> str:
    """Names the backed-up server in the bucket without telling its address."""
    return "server-" + hashlib.sha256(source_key.encode()).hexdigest()[:12]


def connect(cfg: RemoteConfig):
    try:
        import boto3
        from botocore.config import Config as BotoConfig
    except ImportError as exc:
        raise RemoteError(
            "S3 storage needs the boto3 package: pip install 'pgbackup-guard[s3]'"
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

    def _objects(self) -> Iterator[dict[str, Any]]:
        start = f"{self.prefix}/" if self.prefix else ""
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
        enc = self.remote.encryption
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
        if recipients:
            upload = temp / f"{path.name}.age"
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
            "sha256": sha256_file(upload) if recipients else expected,
        }
        if recipients:
            upload.unlink()
        return result

    def pending(self, runs: list[Run], listing: Listing) -> list[Run]:
        """Good local runs that are not off-site yet, newest first."""
        there = {r.run_id for r in listing.runs if is_good(r)}
        return [
            r
            for r in reversed(runs)
            if is_good(r) and not restore_failed(r) and r.run_id not in there
        ]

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
        """Download a run, decrypt it and verify it. The result looks like a local run."""
        data = self._read_manifest(run_id)
        final = into / run_id
        if final.exists():
            raise RemoteError(f"{final} already exists")
        identities = None
        if data.get("encryption"):
            enc = self.remote.encryption
            identity_file = identity_file or (enc.identity_file if enc else None)
            if not identity_file:
                raise CryptoError("this backup is encrypted; give the secret key with --identity")
            identities = load_identities(identity_file)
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
                if identities:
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
        if not plan.paused:
            doomed += [
                (run_id, "unfinished upload")
                for run_id, newest in listing.unfinished.items()
                if now - newest > UNFINISHED_AGE
            ]
        for run_id, why in doomed:
            log.info("%s off-site %s (%s)", "would delete" if dry_run else "deleting", run_id, why)
            if not dry_run:
                try:
                    self.delete(run_id, listing)
                except RemoteError as exc:
                    errors.append(str(exc))
                    continue
            deleted.append(run_id)
        return deleted, plan.paused, errors


def remove_leftovers(storage: Path) -> None:
    """Temporary upload folders of a run that was killed. The caller holds the storage lock."""
    for path in storage.glob(f"{_UPLOAD_PREFIX}*"):
        if path.is_dir() and not path.is_symlink():
            shutil.rmtree(path, ignore_errors=True)


def last_upload(cfg: Config, kind: str) -> dict[str, Any] | None:
    return load_state(cfg.backup.storage, cfg.source.key, f"remote.{kind}")
