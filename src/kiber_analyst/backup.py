from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import tempfile
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Protocol

from kiber_analyst.config_paths import config_path, data_path
from kiber_analyst.jobapi import api_call

DEFAULT_BACKUP_ROOT = data_path("backups")
DEFAULT_BROKER_DATABASE = data_path("broker", "requests.sqlite3")
DEFAULT_DESTINATION: str | None = None
DEFAULT_RCLONE_CONFIG = config_path("rclone.conf")
RECOVERY_PAIRS_DIRECTORY = "recovery-pairs"
RECOVERY_PAIRS_TO_KEEP = 7


class BackupError(RuntimeError):
    """A safe, user-facing backup failure without command output or credentials."""


class Destination(Protocol):
    """Publish a staged backup tree and verify every staged object."""

    name: str

    def publish_and_verify(self, source: Path) -> None: ...


class RcloneDestination:
    """Transport adapter for any configured rclone remote, including future S3."""

    name = "rclone"

    def __init__(
        self,
        remote_root: str,
        *,
        config: Path = DEFAULT_RCLONE_CONFIG,
        binary: str = "rclone",
    ) -> None:
        self.remote_root = _validate_remote_root(remote_root)
        self.config = config
        self.binary = binary

    def _run(self, operation: str, args: list[str]) -> None:
        try:
            result = subprocess.run(
                [self.binary, *args, "--config", str(self.config), "--log-level=ERROR"],
                capture_output=True,
                text=True,
                check=False,
            )
        except OSError:
            raise BackupError(f"rclone {operation} could not start") from None
        if result.returncode:
            raise BackupError(f"rclone {operation} failed (exit {result.returncode})")

    def publish_and_verify(self, source: Path) -> None:
        self._run(
            "copy",
            ["copy", str(source), self.remote_root, "--checksum"],
        )
        self._run(
            "check",
            ["check", str(source), self.remote_root, "--one-way"],
        )


def _validate_remote_root(value: str) -> str:
    if not isinstance(value, str) or "\n" in value or "\x00" in value:
        raise BackupError("Backup destination is invalid")
    match = re.fullmatch(r"([A-Za-z0-9_.-]+):(.+)", value)
    if not match:
        raise BackupError("Backup destination must name a configured rclone remote")
    path = PurePosixPath(match.group(2))
    if path.is_absolute() or any(part in {"", ".", ".."} for part in path.parts):
        raise BackupError("Backup destination path is invalid")
    return f"{match.group(1)}:{path.as_posix()}"


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _write_atomic(path: Path, payload: bytes) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.tmp-{os.getpid()}")
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        os.chmod(path, 0o600)
        directory_fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass


def _regular_file(path: Path, root: Path) -> Path:
    try:
        resolved = path.resolve(strict=True)
    except (OSError, RuntimeError):
        raise BackupError("Backup input is not a regular file inside the backup directory") from None
    if path.is_symlink() or not path.is_file() or root not in resolved.parents:
        raise BackupError("Backup input is not a regular file inside the backup directory")
    return resolved


def _sqlite_connection(path: Path, *, immutable_snapshot: bool = False) -> sqlite3.Connection:
    try:
        resolved = path.resolve(strict=True)
        query = "mode=ro"
        if immutable_snapshot:
            for suffix in ("-wal", "-journal"):
                sidecar = Path(f"{resolved}{suffix}")
                if sidecar.is_symlink() or (sidecar.exists() and sidecar.stat().st_size > 0):
                    raise BackupError("SQLite snapshot is not self-contained")
            query += "&immutable=1"
        return sqlite3.connect(f"{resolved.as_uri()}?{query}", uri=True)
    except BackupError:
        raise
    except (OSError, sqlite3.Error):
        raise BackupError("SQLite backup input cannot be opened safely") from None


def _validate_backup_pair(queue_path: Path, broker_path: Path) -> dict[str, int]:
    """Verify SQLite integrity and every broker request-to-queue job reference."""
    queue_path = Path(queue_path)
    broker_path = Path(broker_path)
    queue_db: sqlite3.Connection | None = None
    broker_db: sqlite3.Connection | None = None
    try:
        queue_db = _sqlite_connection(queue_path, immutable_snapshot=True)
        broker_db = _sqlite_connection(broker_path, immutable_snapshot=True)
        if queue_db.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
            raise BackupError("Queue snapshot failed SQLite integrity check")
        if broker_db.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
            raise BackupError("Broker snapshot failed SQLite integrity check")
        if queue_db.execute("PRAGMA foreign_key_check").fetchone() is not None:
            raise BackupError("Queue snapshot contains broken foreign-key references")
        if broker_db.execute("PRAGMA foreign_key_check").fetchone() is not None:
            raise BackupError("Broker snapshot contains broken foreign-key references")

        queue_tables = {
            row[0]
            for row in queue_db.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        broker_tables = {
            row[0]
            for row in broker_db.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        if "jobs" not in queue_tables or "requests" not in broker_tables or "attempts" not in broker_tables:
            raise BackupError("Queue or broker snapshot schema is incomplete")
        queue_columns = {row[1] for row in queue_db.execute('PRAGMA table_info("jobs")')}
        broker_columns = {row[1] for row in broker_db.execute('PRAGMA table_info("attempts")')}
        if "id" not in queue_columns or not {"request_id", "job_id"}.issubset(broker_columns):
            raise BackupError("Queue or broker snapshot schema is incompatible")

        queue_ids = {row[0] for row in queue_db.execute("SELECT id FROM jobs")}
        referenced_ids = {
            row[0]
            for row in broker_db.execute("SELECT job_id FROM attempts WHERE job_id IS NOT NULL")
        }
        optional_references = (
            ("embed_renewals", "previous_job_id"),
            ("lifecycle_meta", "parent_job_id"),
        )
        for table, column in optional_references:
            if table in broker_tables:
                columns = {row[1] for row in broker_db.execute(f'PRAGMA table_info("{table}")')}
                if column in columns:
                    referenced_ids.update(
                        row[0]
                        for row in broker_db.execute(
                            f'SELECT "{column}" FROM "{table}" WHERE "{column}" IS NOT NULL'
                        )
                    )
        missing = referenced_ids - queue_ids
        if missing:
            raise BackupError("Broker snapshot references jobs missing from the queue snapshot")
        return {"queue_jobs": len(queue_ids), "broker_job_links": len(referenced_ids)}
    except sqlite3.Error:
        raise BackupError("Queue and broker snapshots could not be validated") from None
    finally:
        if broker_db is not None:
            broker_db.close()
        if queue_db is not None:
            queue_db.close()


def snapshot_broker_database(source: Path, backup_root: Path, queue_snapshot: Path) -> Path:
    """Take a private SQLite snapshot of broker requests and validate its queue links."""
    source = Path(source)
    backup_root = Path(backup_root).resolve(strict=True)
    if source.is_symlink() or not source.is_file():
        raise BackupError("Broker database is missing or unsafe")
    broker_dir = backup_root / "broker"
    if broker_dir.is_symlink():
        raise BackupError("Broker backup directory is unsafe")
    broker_dir.mkdir(mode=0o700, exist_ok=True)
    os.chmod(broker_dir, 0o700)
    if broker_dir.resolve(strict=True).parent != backup_root:
        raise BackupError("Broker backup directory escaped the backup root")

    queue_snapshot = _regular_file(Path(queue_snapshot), backup_root)
    target = broker_dir / f"{queue_snapshot.stem}-requests.sqlite3"
    if target.exists() or target.is_symlink():
        raise BackupError("Broker snapshot name already exists")
    descriptor, temporary_name = tempfile.mkstemp(prefix=".broker-snapshot-", suffix=".sqlite3", dir=broker_dir)
    temporary = Path(temporary_name)
    source_db: sqlite3.Connection | None = None
    target_db: sqlite3.Connection | None = None
    descriptor_open = True
    try:
        os.fchmod(descriptor, 0o600)
        os.close(descriptor)
        descriptor_open = False
        source_db = _sqlite_connection(source)
        target_db = sqlite3.connect(temporary)
        source_db.backup(target_db, pages=256, sleep=0.01)
        target_db.commit()
        target_db.close()
        target_db = None
        source_db.close()
        source_db = None
        _validate_backup_pair(queue_snapshot, temporary)
        sync_fd = os.open(temporary, os.O_RDWR)
        try:
            os.fsync(sync_fd)
        finally:
            os.close(sync_fd)
        os.replace(temporary, target)
        os.chmod(target, 0o600)
        directory_fd = os.open(broker_dir, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
        return target
    except BackupError:
        raise
    except (OSError, sqlite3.Error):
        raise BackupError("Broker database snapshot failed safely") from None
    finally:
        if descriptor_open:
            os.close(descriptor)
        if target_db is not None:
            target_db.close()
        if source_db is not None:
            source_db.close()
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass


def _backup_files(
    backup_root: Path,
    queue_snapshot: Path,
    broker_snapshot: Path,
) -> tuple[list[Path], list[Path], list[Path]]:
    root = backup_root.resolve(strict=True)
    queue_files = [_regular_file(Path(queue_snapshot), root)]
    broker_dir = root / "broker"
    if broker_dir.is_symlink() or not broker_dir.is_dir():
        raise BackupError("Broker backup directory is missing or unsafe")
    broker_files = [_regular_file(Path(broker_snapshot), root)]
    if broker_files[0].parent != broker_dir.resolve(strict=True):
        raise BackupError("Broker snapshot is outside the broker backup directory")
    knowledge_dir = root / "knowledge"
    if knowledge_dir.is_symlink() or not knowledge_dir.is_dir():
        raise BackupError("Knowledge backup directory is missing or unsafe")
    knowledge_files = sorted(knowledge_dir.glob("knowledge-*.dump"))
    for path in knowledge_files:
        _regular_file(path, root)
    if not queue_files or not broker_files:
        raise BackupError("Queue or broker snapshot is missing; refusing an incomplete backup")
    if not knowledge_files:
        raise BackupError("Knowledge dump is missing; refusing to publish an incomplete backup")
    _validate_backup_pair(queue_files[0], broker_files[0])
    return queue_files, broker_files, knowledge_files


def _write_sha256sums(directory: Path, files: list[Path]) -> Path:
    lines = [f"{_sha256(path)}  {path.name}" for path in files]
    sums_path = directory / "SHA256SUMS"
    _write_atomic(sums_path, ("\n".join(lines) + "\n").encode("utf-8"))
    return sums_path


def _stage_link(source: Path, target: Path) -> None:
    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    try:
        os.link(source, target)
    except OSError:
        shutil.copyfile(source, target)
        os.chmod(target, 0o600)


def _recovery_pair_root(backup_root: Path) -> Path:
    path = backup_root / RECOVERY_PAIRS_DIRECTORY
    if path.is_symlink():
        raise BackupError("Recovery-pair directory is unsafe")
    path.mkdir(mode=0o700, exist_ok=True)
    os.chmod(path, 0o700)
    if path.resolve(strict=True).parent != backup_root:
        raise BackupError("Recovery-pair directory escaped the backup root")
    return path


def _archive_pair_metadata(pair_dir: Path, backup_root: Path) -> dict[str, object]:
    pair_root = backup_root / RECOVERY_PAIRS_DIRECTORY
    if (
        pair_dir.is_symlink()
        or not pair_dir.is_dir()
        or pair_dir.resolve(strict=True).parent != pair_root.resolve(strict=True)
    ):
        raise BackupError("Recovery pair is not a private directory")
    expected_names = {"pair.json", "queue.sqlite3", "broker.sqlite3"}
    if {entry.name for entry in pair_dir.iterdir()} != expected_names:
        raise BackupError("Recovery pair contents are incomplete or unknown")
    metadata_path = pair_dir / "pair.json"
    queue_path = pair_dir / "queue.sqlite3"
    broker_path = pair_dir / "broker.sqlite3"
    for path in (metadata_path, queue_path, broker_path):
        if path.is_symlink() or not path.is_file():
            raise BackupError("Recovery pair contains an unsafe file")
    try:
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        raise BackupError("Recovery-pair metadata cannot be read") from None
    if (
        not isinstance(metadata, dict)
        or metadata.get("format_version") != 1
        or not isinstance(metadata.get("publication_verified"), bool)
        or not isinstance(metadata.get("queue_source"), str)
        or Path(metadata["queue_source"]).name != metadata["queue_source"]
        or not isinstance(metadata.get("broker_source"), str)
        or Path(metadata["broker_source"]).name != metadata["broker_source"]
    ):
        raise BackupError("Recovery-pair metadata is invalid")
    for path, size_key, hash_key in (
        (queue_path, "queue_size_bytes", "queue_sha256"),
        (broker_path, "broker_size_bytes", "broker_sha256"),
    ):
        if path.stat().st_size != metadata.get(size_key) or _sha256(path) != metadata.get(hash_key):
            raise BackupError("Recovery-pair checksum mismatch")
    _validate_backup_pair(queue_path, broker_path)
    return metadata


def _archive_pair(
    backup_root: Path,
    queue_snapshot: Path,
    broker_snapshot: Path,
    *,
    publication_verified: bool,
    manifest_name: str | None,
) -> Path:
    root = backup_root.resolve(strict=True)
    queue_snapshot = _regular_file(Path(queue_snapshot), root)
    broker_snapshot = _regular_file(Path(broker_snapshot), root)
    broker_dir = root / "broker"
    if broker_snapshot.parent != broker_dir.resolve(strict=True):
        raise BackupError("Broker snapshot is outside the broker backup directory")
    _validate_backup_pair(queue_snapshot, broker_snapshot)
    if not re.fullmatch(r"(?:daily|preupgrade)-[A-Za-z0-9_.-]+", queue_snapshot.stem):
        raise BackupError("Queue snapshot name cannot be retained safely")

    pair_root = _recovery_pair_root(root)
    final = pair_root / f"pair-{queue_snapshot.stem}"
    if final.exists() or final.is_symlink():
        metadata = _archive_pair_metadata(final, root)
        if (
            metadata["queue_source"] != queue_snapshot.name
            or metadata["broker_source"] != broker_snapshot.name
            or metadata["queue_sha256"] != _sha256(queue_snapshot)
            or metadata["broker_sha256"] != _sha256(broker_snapshot)
        ):
            raise BackupError("Existing recovery pair does not match the snapshots")
        if publication_verified and not metadata["publication_verified"]:
            metadata["publication_verified"] = True
            metadata["manifest_name"] = manifest_name
            _write_atomic(final / "pair.json", (json.dumps(metadata, indent=2) + "\n").encode())
        return final

    staging = Path(tempfile.mkdtemp(prefix=".pair-staging-", dir=pair_root))
    try:
        archived_queue = staging / "queue.sqlite3"
        archived_broker = staging / "broker.sqlite3"
        for source, target in (
            (queue_snapshot, archived_queue),
            (broker_snapshot, archived_broker),
        ):
            shutil.copyfile(source, target)
            os.chmod(target, 0o600)
        metadata = {
            "format_version": 1,
            "queue_source": queue_snapshot.name,
            "broker_source": broker_snapshot.name,
            "queue_size_bytes": queue_snapshot.stat().st_size,
            "broker_size_bytes": broker_snapshot.stat().st_size,
            "queue_sha256": _sha256(queue_snapshot),
            "broker_sha256": _sha256(broker_snapshot),
            "publication_verified": publication_verified,
            "manifest_name": manifest_name,
        }
        _write_atomic(staging / "pair.json", (json.dumps(metadata, indent=2) + "\n").encode())
        for path in (archived_queue, archived_broker):
            descriptor = os.open(path, os.O_RDONLY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
        directory_fd = os.open(staging, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
        os.replace(staging, final)
        directory_fd = os.open(pair_root, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
        return final
    except (OSError, sqlite3.Error):
        raise BackupError("Recovery pair could not be archived safely") from None
    finally:
        if staging.exists() and not staging.is_symlink() and staging.parent.resolve() == pair_root:
            shutil.rmtree(staging)


def _preserve_previous_pair(backup_root: Path) -> Path | None:
    """Keep a verifiable local pair before the worker prunes daily queue snapshots."""
    root = backup_root.resolve(strict=True)
    pair_root = root / RECOVERY_PAIRS_DIRECTORY
    if pair_root.exists() and not pair_root.is_symlink():
        valid_archives: list[Path] = []
        for pair_dir in pair_root.iterdir():
            if not pair_dir.name.startswith("pair-") or pair_dir.is_symlink():
                continue
            try:
                _archive_pair_metadata(pair_dir, root)
                valid_archives.append(pair_dir)
            except BackupError:
                continue
        if valid_archives:
            return max(valid_archives, key=lambda path: path.name)

    for manifest_path in sorted(root.glob("manifest-*.json"), reverse=True):
        if manifest_path.is_symlink() or not manifest_path.is_file():
            continue
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            continue
        if not isinstance(manifest, dict) or not isinstance(manifest.get("files"), list):
            continue
        entries = manifest["files"]
        queue_entry = next(
            (
                item
                for item in entries
                if isinstance(item, dict)
                and item.get("category") == "queue"
                and isinstance(item.get("remote_path"), str)
                and item["remote_path"].startswith("queue/")
                and item["remote_path"].endswith(".sqlite3")
            ),
            None,
        )
        broker_entry = next(
            (
                item
                for item in entries
                if isinstance(item, dict)
                and item.get("category") == "broker"
                and isinstance(item.get("remote_path"), str)
                and item["remote_path"].startswith("broker/")
                and item["remote_path"].endswith(".sqlite3")
            ),
            None,
        )
        if queue_entry is None or broker_entry is None:
            continue
        queue_name = Path(queue_entry["remote_path"]).name
        broker_name = Path(broker_entry["remote_path"]).name
        if queue_name != queue_entry["remote_path"].removeprefix("queue/") or broker_name != broker_entry[
            "remote_path"
        ].removeprefix("broker/"):
            continue
        queue_snapshot = root / queue_name
        broker_snapshot = root / "broker" / broker_name
        try:
            queue_snapshot = _regular_file(queue_snapshot, root)
            broker_snapshot = _regular_file(broker_snapshot, root)
            if (
                queue_snapshot.stat().st_size != queue_entry.get("size_bytes")
                or _sha256(queue_snapshot) != queue_entry.get("sha256")
                or broker_snapshot.stat().st_size != broker_entry.get("size_bytes")
                or _sha256(broker_snapshot) != broker_entry.get("sha256")
            ):
                continue
            return _archive_pair(
                root,
                queue_snapshot,
                broker_snapshot,
                publication_verified=False,
                manifest_name=manifest_path.name,
            )
        except BackupError:
            continue
    return None


def _prune_recovery_pairs(backup_root: Path, *, warnings: list[str] | None = None) -> int:
    """Prune only old, verified pair archives; unknown or unverified data stays put."""
    root = backup_root.resolve(strict=True)
    pair_root = root / RECOVERY_PAIRS_DIRECTORY
    if not pair_root.exists() or pair_root.is_symlink():
        return 0
    verified: list[tuple[Path, dict[str, object]]] = []
    all_valid: list[dict[str, object]] = []
    for pair_dir in pair_root.iterdir():
        if not pair_dir.name.startswith("pair-") or pair_dir.is_symlink():
            continue
        try:
            metadata = _archive_pair_metadata(pair_dir, root)
        except BackupError:
            continue
        all_valid.append(metadata)
        if metadata["publication_verified"]:
            verified.append((pair_dir, metadata))
    verified.sort(key=lambda item: item[0].name, reverse=True)
    stale = verified[RECOVERY_PAIRS_TO_KEEP:]
    protected_broker_names = {
        str(metadata["broker_source"])
        for _, metadata in verified[:RECOVERY_PAIRS_TO_KEEP]
    } | {
        str(metadata["broker_source"])
        for metadata in all_valid
        if not metadata["publication_verified"]
    }
    pruned_broker = 0
    for pair_dir, metadata in stale:
        try:
            # Recheck immediately before pruning. If an archive changed since the
            # scan, leave it and its broker source untouched for operator review.
            _archive_pair_metadata(pair_dir, root)
            queue_source = root / str(metadata["queue_source"])
            broker_source = root / "broker" / str(metadata["broker_source"])
            # The worker owns queue snapshot retention. Remove a broker file only
            # after its queue counterpart has aged out and this verified archive is
            # being retired as a complete unit.
            if (
                str(metadata["broker_source"]) not in protected_broker_names
                and not queue_source.exists()
                and not queue_source.is_symlink()
                and broker_source.parent.resolve(strict=True) == (root / "broker").resolve(strict=True)
                and broker_source.is_file()
                and not broker_source.is_symlink()
                and broker_source.stat().st_size == metadata["broker_size_bytes"]
                and _sha256(broker_source) == metadata["broker_sha256"]
            ):
                broker_source.unlink()
                pruned_broker += 1
                directory_fd = os.open(broker_source.parent, os.O_RDONLY)
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
            shutil.rmtree(pair_dir)
            directory_fd = os.open(pair_root, os.O_RDONLY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        except (BackupError, OSError, sqlite3.Error):
            if warnings is not None:
                warnings.append("RECOVERY_PAIR_PRUNE_FAILED")
    return pruned_broker


def publish_backups(
    backup_root: Path,
    destination: Destination,
    *,
    queue_snapshot: Path,
    broker_snapshot: Path,
    now: datetime | None = None,
) -> dict[str, object]:
    """Publish a linked queue/broker snapshot and knowledge dumps as one tree."""
    backup_root = backup_root.resolve(strict=True)
    queue_files, broker_files, knowledge_files = _backup_files(
        backup_root, queue_snapshot, broker_snapshot
    )
    broker_dir = backup_root / "broker"
    knowledge_dir = backup_root / "knowledge"
    queue_sums = _write_sha256sums(backup_root, queue_files)
    broker_sums = _write_sha256sums(broker_dir, broker_files)
    knowledge_sums = _write_sha256sums(knowledge_dir, knowledge_files)
    created = now or datetime.now(timezone.utc)
    if created.tzinfo is None:
        raise BackupError("Manifest timestamp must include a timezone")
    stamp = created.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    manifest_path = backup_root / f"manifest-{stamp}.json"
    files: list[dict[str, object]] = []
    for category, paths, sums in (
        ("queue", queue_files, queue_sums),
        ("broker", broker_files, broker_sums),
        ("knowledge", knowledge_files, knowledge_sums),
    ):
        for path in [*paths, sums]:
            remote_path = f"{category}/{path.name}"
            files.append(
                {
                    "category": category,
                    "remote_path": remote_path,
                    "sha256": _sha256(path),
                    "size_bytes": path.stat().st_size,
                }
            )
    manifest = {
        "format_version": 1,
        "created_at": created.astimezone(timezone.utc).isoformat(),
        "destination_backend": destination.name,
        "files": files,
    }
    manifest_bytes = (json.dumps(manifest, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    _write_atomic(manifest_path, manifest_bytes)

    with tempfile.TemporaryDirectory(prefix=".publish-", dir=backup_root) as stage_name:
        stage = Path(stage_name)
        for path in queue_files:
            _stage_link(path, stage / "queue" / path.name)
        _stage_link(queue_sums, stage / "queue" / "SHA256SUMS")
        for path in broker_files:
            _stage_link(path, stage / "broker" / path.name)
        _stage_link(broker_sums, stage / "broker" / "SHA256SUMS")
        for path in knowledge_files:
            _stage_link(path, stage / "knowledge" / path.name)
        _stage_link(knowledge_sums, stage / "knowledge" / "SHA256SUMS")
        _stage_link(manifest_path, stage / "manifests" / manifest_path.name)
        destination.publish_and_verify(stage)

    # The destination has already confirmed the published manifest and objects.
    # Local retention maintenance must not turn that successful publication into
    # an apparent failed backup, which would encourage a duplicate retry.
    recovery_warnings: list[str] = []
    recovery_pair_name: str | None = None
    pruned_broker_snapshots = 0
    try:
        recovery_pair = _archive_pair(
            backup_root,
            queue_files[0],
            broker_files[0],
            publication_verified=True,
            manifest_name=manifest_path.name,
        )
        recovery_pair_name = recovery_pair.name
        pruned_broker_snapshots = _prune_recovery_pairs(backup_root, warnings=recovery_warnings)
    except (BackupError, OSError, sqlite3.Error):
        recovery_warnings.append("RECOVERY_RETENTION_MAINTENANCE_FAILED")

    return {
        "manifest": manifest_path.name,
        "queue_files": len(queue_files),
        "broker_files": len(broker_files),
        "knowledge_files": len(knowledge_files),
        "recovery_pair": recovery_pair_name,
        "pruned_broker_snapshots": pruned_broker_snapshots,
        "local_recovery_status": "degraded" if recovery_warnings else "verified",
        "warnings": sorted(set(recovery_warnings)),
        "verified": True,
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Back up the kiber-analyst queue and knowledge database")
    parser.add_argument(
        "--destination",
        default=os.environ.get("KIBER_ANALYST_BACKUP_DESTINATION", DEFAULT_DESTINATION),
    )
    parser.add_argument(
        "--backup-root",
        type=Path,
        default=Path(os.environ.get("KIBER_ANALYST_BACKUP_ROOT", DEFAULT_BACKUP_ROOT)),
    )
    parser.add_argument(
        "--broker-database",
        type=Path,
        default=Path(os.environ.get("KIBER_ANALYST_BROKER_DATABASE", DEFAULT_BROKER_DATABASE)),
    )
    parser.add_argument(
        "--rclone-config",
        type=Path,
        default=Path(os.environ.get("RCLONE_CONFIG", DEFAULT_RCLONE_CONFIG)),
    )
    parser.add_argument(
        "--rclone-bin",
        default=os.environ.get("RCLONE_BIN", "rclone"),
    )
    parser.add_argument(
        "--verify-pair",
        nargs=2,
        metavar=("QUEUE_SNAPSHOT", "BROKER_SNAPSHOT"),
        help="read-only integrity and request/job-link check for restored SQLite snapshots",
    )
    args = parser.parse_args(argv)
    if args.verify_pair:
        try:
            report = _validate_backup_pair(Path(args.verify_pair[0]), Path(args.verify_pair[1]))
        except BackupError as exc:
            parser.exit(1, f"kiber-analyst backup verification failed: {exc}\n")
        print(json.dumps({"status": "verified", **report}, ensure_ascii=False))
        return 0
    if not args.destination:
        parser.error("provide --destination or KIBER_ANALYST_BACKUP_DESTINATION")

    try:
        if args.backup_root.exists():
            _preserve_previous_pair(args.backup_root.resolve(strict=True))
        queue_result = api_call("backup")
        backup_path = Path(queue_result["backup_path"]).resolve(strict=True)
        backup_root = args.backup_root.resolve(strict=True)
        if backup_path.parent != backup_root:
            raise BackupError("Worker backup path is outside the configured backup directory")
        broker_snapshot = snapshot_broker_database(
            args.broker_database, backup_root, backup_path
        )
        destination = RcloneDestination(
            args.destination,
            config=args.rclone_config,
            binary=args.rclone_bin,
        )
        report = publish_backups(
            backup_root,
            destination,
            queue_snapshot=backup_path,
            broker_snapshot=broker_snapshot,
        )
    except BackupError as exc:
        parser.exit(1, f"kiber-analyst backup failed: {exc}\n")
    except Exception as exc:  # noqa: BLE001 - do not print provider, config, or command data.
        parser.exit(1, f"kiber-analyst backup failed ({type(exc).__name__})\n")
    print(
        json.dumps(
            {
                "queue_backup": backup_path.name,
                "broker_backup": broker_snapshot.name,
                **report,
            },
            ensure_ascii=False,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
