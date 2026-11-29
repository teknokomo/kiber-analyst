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
    if path.is_symlink() or not path.is_file() or root not in path.resolve().parents:
        raise BackupError("Backup input is not a regular file inside the backup directory")
    return path


def _sqlite_connection(path: Path) -> sqlite3.Connection:
    try:
        return sqlite3.connect(f"{path.resolve(strict=True).as_uri()}?mode=ro", uri=True)
    except (OSError, sqlite3.Error):
        raise BackupError("SQLite backup input cannot be opened safely") from None


def _validate_backup_pair(queue_path: Path, broker_path: Path) -> dict[str, int]:
    """Verify SQLite integrity and every broker request-to-queue job reference."""
    queue_path = Path(queue_path)
    broker_path = Path(broker_path)
    queue_db: sqlite3.Connection | None = None
    broker_db: sqlite3.Connection | None = None
    try:
        queue_db = _sqlite_connection(queue_path)
        broker_db = _sqlite_connection(broker_path)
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

    return {
        "manifest": manifest_path.name,
        "queue_files": len(queue_files),
        "broker_files": len(broker_files),
        "knowledge_files": len(knowledge_files),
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
