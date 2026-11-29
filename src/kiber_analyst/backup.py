from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import sqlite3
import stat
import subprocess
import tempfile
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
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


@dataclass(frozen=True)
class _FrozenInput:
    source: Path
    staged: Path
    size_bytes: int
    sha256: str
    source_signature: tuple[int, int, int, int, int]


@dataclass(frozen=True)
class _PairCandidate:
    timestamp: str
    snapshot_mtime_ns: int | None
    priority: int
    name: str
    queue_path: Path
    broker_path: Path | None
    manifest_name: str | None
    queue_name: str
    broker_name: str
    queue_size: int
    queue_sha256: str
    broker_size: int
    broker_sha256: str

    @property
    def identity(self) -> tuple[str, str, int, str, int, str]:
        return (
            self.queue_name,
            self.broker_name,
            self.queue_size,
            self.queue_sha256,
            self.broker_size,
            self.broker_sha256,
        )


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


def _file_signature(info: os.stat_result) -> tuple[int, int, int, int, int]:
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _copy_frozen_input(source: Path, target: Path, root: Path) -> _FrozenInput:
    """Copy one stable input into the private publication tree and hash those bytes."""
    resolved = _regular_file(source, root)
    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    source_fd = -1
    target_fd = -1
    completed = False
    try:
        source_fd = os.open(resolved, flags)
        before = os.fstat(source_fd)
        path_before = os.stat(resolved, follow_symlinks=False)
        if (
            not stat.S_ISREG(before.st_mode)
            or not stat.S_ISREG(path_before.st_mode)
            or _file_signature(before) != _file_signature(path_before)
        ):
            raise BackupError("Backup input changed while being prepared")
        target_fd = os.open(
            target,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0),
            0o600,
        )
        digest = hashlib.sha256()
        copied = 0
        while True:
            block = os.read(source_fd, 1024 * 1024)
            if not block:
                break
            digest.update(block)
            copied += len(block)
            view = memoryview(block)
            while view:
                written = os.write(target_fd, view)
                view = view[written:]
        os.fsync(target_fd)
        after = os.fstat(source_fd)
        path_after = os.stat(resolved, follow_symlinks=False)
        if (
            _file_signature(before) != _file_signature(after)
            or _file_signature(before) != _file_signature(path_after)
            or copied != before.st_size
        ):
            raise BackupError("Backup input changed while being prepared")
        os.fchmod(target_fd, 0o400)
        os.fsync(target_fd)
        completed = True
        return _FrozenInput(
            source=resolved,
            staged=target,
            size_bytes=copied,
            sha256=digest.hexdigest(),
            source_signature=_file_signature(before),
        )
    except BackupError:
        raise
    except OSError:
        raise BackupError("Backup input could not be staged safely") from None
    finally:
        if source_fd >= 0:
            os.close(source_fd)
        if target_fd >= 0:
            os.close(target_fd)
        if not completed:
            try:
                target.unlink()
            except FileNotFoundError:
                pass


def _verify_frozen_inputs(inputs: Sequence[_FrozenInput]) -> None:
    """Reject source replacement or mutation after its immutable copy was made."""
    for item in inputs:
        source_fd = -1
        try:
            source_fd = os.open(item.source, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
            before = os.fstat(source_fd)
            path_before = os.stat(item.source, follow_symlinks=False)
            if (
                not stat.S_ISREG(before.st_mode)
                or _file_signature(before) != item.source_signature
                or _file_signature(path_before) != item.source_signature
            ):
                raise BackupError("Backup input changed while being prepared")
            digest = hashlib.sha256()
            size = 0
            while True:
                block = os.read(source_fd, 1024 * 1024)
                if not block:
                    break
                digest.update(block)
                size += len(block)
            after = os.fstat(source_fd)
            path_after = os.stat(item.source, follow_symlinks=False)
            if (
                _file_signature(after) != item.source_signature
                or _file_signature(path_after) != item.source_signature
                or size != item.size_bytes
                or digest.hexdigest() != item.sha256
            ):
                raise BackupError("Backup input changed while being prepared")
        except BackupError:
            raise
        except OSError:
            raise BackupError("Backup input changed while being prepared") from None
        finally:
            if source_fd >= 0:
                os.close(source_fd)


def _verify_staged_objects(stage: Path, entries: Sequence[dict[str, object]]) -> None:
    for entry in entries:
        relative = entry.get("remote_path")
        if not isinstance(relative, str):
            raise BackupError("Prepared backup manifest is invalid")
        path = stage.joinpath(*PurePosixPath(relative).parts)
        try:
            resolved = path.resolve(strict=True)
            if path.is_symlink() or not path.is_file() or stage not in resolved.parents:
                raise BackupError("Prepared backup object is unsafe")
            if (
                type(entry.get("size_bytes")) is not int
                or path.stat().st_size != entry["size_bytes"]
                or _sha256(path) != entry.get("sha256")
            ):
                raise BackupError("Prepared backup object changed before publication")
        except BackupError:
            raise
        except OSError:
            raise BackupError("Prepared backup object is unavailable") from None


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


def _write_immutable(path: Path, payload: bytes) -> None:
    """Atomically create a new backup object without replacing an older object."""
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.tmp-", dir=path.parent)
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temporary, path)
        except FileExistsError:
            raise BackupError("Immutable backup object already exists") from None
        directory_fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    except OSError:
        raise BackupError("Immutable backup object could not be created safely") from None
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


def _table_names(connection: sqlite3.Connection) -> set[str]:
    return {
        row[0]
        for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")
    }


def _table_columns(connection: sqlite3.Connection, table: str) -> set[str]:
    quoted = table.replace('"', '""')
    return {row[1] for row in connection.execute(f'PRAGMA table_info("{quoted}")')}


def _require_columns(
    connection: sqlite3.Connection,
    tables: set[str],
    table: str,
    required: set[str],
    *,
    label: str,
) -> None:
    if table not in tables or not required.issubset(_table_columns(connection, table)):
        raise BackupError(f"{label} snapshot schema is incomplete or incompatible")


def _has_unique_key(connection: sqlite3.Connection, table: str, columns: tuple[str, ...]) -> bool:
    actual = _table_columns(connection, table)
    if not set(columns).issubset(actual):
        return False
    quoted_table = table.replace('"', '""')
    primary = sorted(
        (row[5], row[1])
        for row in connection.execute(f'PRAGMA table_info("{quoted_table}")')
        if row[5]
    )
    if tuple(name for _, name in primary) == columns:
        return True
    for index in connection.execute(f'PRAGMA index_list("{quoted_table}")'):
        if not index[2] or (len(index) > 4 and index[4]):
            continue
        quoted_index = index[1].replace('"', '""')
        indexed = tuple(
            row[2]
            for row in connection.execute(f'PRAGMA index_info("{quoted_index}")')
        )
        if indexed == columns:
            return True
    return False


def _require_unique_key(
    connection: sqlite3.Connection,
    table: str,
    columns: tuple[str, ...],
    *,
    label: str,
) -> None:
    if not _has_unique_key(connection, table, columns):
        raise BackupError(f"{label} snapshot schema is missing a required unique key")


def _require_not_null(
    connection: sqlite3.Connection,
    table: str,
    columns: set[str],
    *,
    label: str,
) -> None:
    quoted = table.replace('"', '""')
    rows = connection.execute(f'PRAGMA table_info("{quoted}")').fetchall()
    required = {row[1] for row in rows if row[3] or row[5]}
    if not columns.issubset(required):
        raise BackupError(f"{label} snapshot schema is missing required non-null fields")


def _require_no_orphans(
    connection: sqlite3.Connection,
    source_table: str,
    source_column: str,
    target_table: str,
    target_column: str,
    *,
    label: str,
) -> int:
    query = (
        f'SELECT count(*) FROM "{source_table}" AS source '
        f'LEFT JOIN "{target_table}" AS target '
        f'ON target."{target_column}"=source."{source_column}" '
        f'WHERE source."{source_column}" IS NOT NULL '
        f'AND target."{target_column}" IS NULL'
    )
    if connection.execute(query).fetchone()[0]:
        raise BackupError(f"{label} snapshot contains an orphaned application reference")
    return connection.execute(
        f'SELECT count(*) FROM "{source_table}" WHERE "{source_column}" IS NOT NULL'
    ).fetchone()[0]


_QUEUE_BASE_COLUMNS = {
    "jobs": {
        "id", "operation", "command_json", "fingerprint", "idempotency_key", "state",
        "priority", "created_at", "updated_at", "deadline_at", "next_run_at",
        "checkpoint_json", "progress_json", "diagnostic_json", "result_path",
        "result_sha256", "delivered_at", "cancel_requested",
    },
    "job_items": {
        "id", "job_id", "item_key", "fingerprint", "state", "checkpoint_json",
        "artifact_path", "artifact_sha256", "updated_at",
    },
    "attempts": {
        "id", "job_id", "item_id", "profile", "provider", "model", "started_at",
        "finished_at", "http_code", "category", "retry_info_json", "quota_usage_json",
        "outcome_uncertain", "status", "diagnostic",
    },
    "quota_buckets": {
        "scope", "provider", "model", "metric", "window_name", "window_seconds",
        "quota_limit", "used", "reserved", "available_at", "updated_at",
    },
    "quota_reservations": {
        "id", "attempt_id", "job_id", "scope", "provider", "model", "metric",
        "window_name", "window_seconds", "amount", "created_at", "state", "expires_at",
    },
    "routing_state": {
        "pool_name", "cursor_index", "weighted_current_json", "disabled_profiles_json",
        "cooldowns_json", "updated_at",
    },
    "job_events": {"seq", "job_id", "at", "kind", "details_json"},
}

_QUEUE_V2_COLUMNS = {
    "interactive_requests": {
        "id", "project_slug", "model", "query_sha256", "state", "created_at",
        "updated_at", "finished_at", "diagnostic_json", "outcome_uncertain",
    },
    "interactive_attempts": {
        "id", "request_id", "attempt_no", "profile", "provider", "model", "started_at",
        "finished_at", "http_code", "category", "retry_after_seconds", "outcome_uncertain",
        "status",
    },
    "quota_events": {
        "id", "attempt_id", "request_id", "scope", "provider", "model", "metric",
        "window_name", "window_seconds", "amount", "created_at", "state", "expires_at",
    },
}

_BROKER_REQUIRED_COLUMNS = {
    "requests": {
        "id", "owner", "source", "fingerprint", "operation", "argv", "attempt", "created",
        "updated", "state", "counts", "error_code",
    },
    "attempts": {
        "request_id", "attempt", "job_id", "bound", "state", "counts", "error_code", "checked",
    },
}

_QUEUE_REQUIRED_NOT_NULL = {
    "jobs": {
        "id", "operation", "command_json", "fingerprint", "idempotency_key", "state", "priority",
        "created_at", "updated_at", "deadline_at", "checkpoint_json", "progress_json",
        "diagnostic_json", "cancel_requested",
    },
    "job_items": {
        "id", "job_id", "item_key", "fingerprint", "state", "checkpoint_json", "updated_at",
    },
    "attempts": {
        "id", "job_id", "profile", "provider", "model", "started_at", "retry_info_json",
        "quota_usage_json", "outcome_uncertain", "status",
    },
    "quota_buckets": {
        "scope", "provider", "model", "metric", "window_name", "window_seconds", "used",
        "reserved", "updated_at",
    },
    "quota_reservations": {
        "id", "attempt_id", "job_id", "scope", "provider", "model", "metric", "window_name",
        "window_seconds", "amount", "created_at", "state", "expires_at",
    },
    "routing_state": {
        "pool_name", "cursor_index", "weighted_current_json", "disabled_profiles_json", "cooldowns_json",
        "updated_at",
    },
    "job_events": {"at", "kind", "details_json"},
}

_QUEUE_V2_REQUIRED_NOT_NULL = {
    "interactive_requests": {
        "id", "project_slug", "model", "query_sha256", "state", "created_at", "updated_at",
        "diagnostic_json", "outcome_uncertain",
    },
    "interactive_attempts": {
        "id", "request_id", "attempt_no", "profile", "provider", "model", "started_at",
        "outcome_uncertain", "status",
    },
    "quota_events": {
        "id", "attempt_id", "request_id", "scope", "provider", "model", "metric", "window_name",
        "window_seconds", "amount", "created_at", "state", "expires_at",
    },
}

_BROKER_REQUIRED_NOT_NULL = {
    "requests": {
        "id", "owner", "source", "fingerprint", "operation", "argv", "attempt", "created", "updated",
        "state", "counts",
    },
    "attempts": {"request_id", "attempt", "job_id", "bound", "state", "counts"},
}

# Broker.__init__ creates these tables when absent. If a table already exists,
# CREATE TABLE IF NOT EXISTS will not repair it, so validate its usable shape.
# managed_sources.metadata is excluded because Broker has a supported additive
# migration for that column during initialization.
_BROKER_OPTIONAL_TABLES: dict[str, tuple[set[str], set[str], tuple[tuple[str, ...], ...]]] = {
    "embed_renewals": (
        {
            "previous_request_id", "request_id", "previous_job_id", "base_fingerprint",
            "reason", "completed_batches", "created",
        },
        {
            "previous_request_id", "request_id", "previous_job_id", "base_fingerprint",
            "reason", "completed_batches", "created",
        },
        (("previous_request_id",), ("request_id",)),
    ),
    "audit_log": (
        {"seq", "at", "owner", "command", "source", "request_id", "job_id", "result"},
        {"seq", "at", "owner", "command", "result"},
        (("seq",),),
    ),
    "asr_request_meta": (
        {"request_id", "input_fingerprint", "run_id", "phase", "selected_refs_json"},
        {"request_id", "input_fingerprint", "run_id", "phase", "selected_refs_json"},
        (("request_id",),),
    ),
    "asr_operation_slots": (
        {
            "project", "source", "family", "request_id", "owner", "operation",
            "fingerprint", "created",
        },
        {
            "project", "source", "family", "request_id", "owner", "operation",
            "fingerprint", "created",
        },
        (("project", "source", "family"), ("request_id",)),
    ),
    "project_grants": (
        {"owner", "project", "title", "request_key", "created"},
        {"owner", "project", "title", "request_key", "created"},
        (("owner", "project"),),
    ),
    "managed_sources": (
        {"owner", "source", "project", "provider", "added"},
        {"owner", "source", "project", "provider", "added"},
        (("owner", "source", "project"),),
    ),
    "project_search_scope": (
        {"request_id", "project", "query_sha256", "result_limit", "request_fingerprint"},
        {"request_id", "project", "query_sha256", "result_limit", "request_fingerprint"},
        (("request_id",),),
    ),
}


def _validate_backup_pair(queue_path: Path, broker_path: Path) -> dict[str, int | str]:
    """Validate supported application schemas and explicit queue/broker references.

    SQLite integrity is necessary but does not establish application readiness.
    The broker has no PRAGMA user_version; its accepted version is therefore a
    structural contract for the current requests/attempts schema plus additive
    tables that Broker.__init__ can create on startup.
    """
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

        queue_tables = _table_names(queue_db)
        broker_tables = _table_names(broker_db)
        queue_version = int(queue_db.execute("PRAGMA user_version").fetchone()[0])
        if queue_version not in {1, 2, 3, 4}:
            raise BackupError("Queue snapshot schema version is unsupported")
        for table, columns in _QUEUE_BASE_COLUMNS.items():
            _require_columns(queue_db, queue_tables, table, columns, label="Queue")
            _require_not_null(
                queue_db, table, _QUEUE_REQUIRED_NOT_NULL[table], label="Queue"
            )
        if queue_version >= 2:
            for table, columns in _QUEUE_V2_COLUMNS.items():
                _require_columns(queue_db, queue_tables, table, columns, label="Queue")
                _require_not_null(
                    queue_db, table, _QUEUE_V2_REQUIRED_NOT_NULL[table], label="Queue"
                )
            if not queue_db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='view' AND name='quota_ledger'"
            ).fetchone():
                raise BackupError("Queue snapshot schema is incomplete or incompatible")
            _require_unique_key(queue_db, "interactive_requests", ("id",), label="Queue")
            _require_unique_key(queue_db, "interactive_attempts", ("id",), label="Queue")
            _require_unique_key(
                queue_db, "interactive_attempts", ("request_id", "attempt_no"), label="Queue"
            )
            _require_unique_key(queue_db, "quota_events", ("id",), label="Queue")
        if queue_version >= 3:
            _require_columns(
                queue_db, queue_tables, "jobs", {"schedule_owner"}, label="Queue"
            )
        if queue_version >= 4:
            _require_columns(
                queue_db,
                queue_tables,
                "cancelled_idempotency_keys",
                {"idempotency_key", "created_at"},
                label="Queue",
            )
            _require_not_null(
                queue_db,
                "cancelled_idempotency_keys",
                {"idempotency_key", "created_at"},
                label="Queue",
            )
            _require_unique_key(
                queue_db, "cancelled_idempotency_keys", ("idempotency_key",), label="Queue"
            )
        _require_unique_key(queue_db, "jobs", ("id",), label="Queue")
        _require_unique_key(queue_db, "jobs", ("idempotency_key",), label="Queue")
        _require_unique_key(queue_db, "job_items", ("id",), label="Queue")
        _require_unique_key(queue_db, "job_items", ("job_id", "item_key"), label="Queue")
        _require_unique_key(queue_db, "attempts", ("id",), label="Queue")
        _require_unique_key(
            queue_db,
            "quota_buckets",
            ("scope", "provider", "model", "metric", "window_name"),
            label="Queue",
        )
        _require_unique_key(queue_db, "quota_reservations", ("id",), label="Queue")
        _require_unique_key(queue_db, "routing_state", ("pool_name",), label="Queue")
        _require_unique_key(queue_db, "job_events", ("seq",), label="Queue")

        for table, columns in _BROKER_REQUIRED_COLUMNS.items():
            _require_columns(broker_db, broker_tables, table, columns, label="Broker")
            _require_not_null(
                broker_db, table, _BROKER_REQUIRED_NOT_NULL[table], label="Broker"
            )
        _require_unique_key(broker_db, "requests", ("id",), label="Broker")
        _require_unique_key(
            broker_db,
            "requests",
            ("owner", "source", "fingerprint", "operation"),
            label="Broker",
        )
        _require_unique_key(broker_db, "attempts", ("request_id", "attempt"), label="Broker")
        _require_unique_key(broker_db, "attempts", ("job_id",), label="Broker")

        for table, (required, not_null, unique_keys) in _BROKER_OPTIONAL_TABLES.items():
            if table not in broker_tables:
                # Broker.__init__ creates missing helper tables on startup.
                continue
            columns = _table_columns(broker_db, table)
            effective_not_null = set(not_null)
            if table == "managed_sources" and "metadata" in columns:
                effective_not_null.add("metadata")
            table_info = broker_db.execute(f'PRAGMA table_info("{table}")').fetchall()
            not_null_columns = {row[1] for row in table_info if row[3] or row[5]}
            if (
                not required.issubset(columns)
                or not effective_not_null.issubset(not_null_columns)
                or any(not _has_unique_key(broker_db, table, key) for key in unique_keys)
            ):
                raise BackupError(f"Broker snapshot table {table} is incompatible")

        # Validate application references explicitly. foreign_key_check is only an
        # additional guard: it cannot detect an orphan when a legacy table lacks
        # the corresponding FOREIGN KEY declaration.
        _require_no_orphans(queue_db, "job_items", "job_id", "jobs", "id", label="Queue")
        _require_no_orphans(queue_db, "attempts", "job_id", "jobs", "id", label="Queue")
        _require_no_orphans(queue_db, "attempts", "item_id", "job_items", "id", label="Queue")
        _require_no_orphans(
            queue_db, "quota_reservations", "attempt_id", "attempts", "id", label="Queue"
        )
        _require_no_orphans(
            queue_db, "quota_reservations", "job_id", "jobs", "id", label="Queue"
        )
        _require_no_orphans(queue_db, "job_events", "job_id", "jobs", "id", label="Queue")
        if queue_version >= 2:
            _require_no_orphans(
                queue_db, "interactive_attempts", "request_id", "interactive_requests", "id",
                label="Queue",
            )
            _require_no_orphans(
                queue_db, "quota_events", "attempt_id", "interactive_attempts", "id", label="Queue"
            )
            _require_no_orphans(
                queue_db, "quota_events", "request_id", "interactive_requests", "id", label="Queue"
            )

        request_ids = {row[0] for row in broker_db.execute("SELECT id FROM requests")}
        queue_ids = {row[0] for row in queue_db.execute("SELECT id FROM jobs")}
        attempt_rows = broker_db.execute(
            "SELECT request_id,job_id FROM attempts"
        ).fetchall()
        orphan_requests = {row[0] for row in attempt_rows if row[0] not in request_ids}
        if orphan_requests:
            raise BackupError("Broker snapshot contains attempts for missing requests")
        referenced_ids = {row[1] for row in attempt_rows if row[1] is not None}

        optional_references = (
            ("embed_renewals", "request_id", "requests", "id"),
            ("embed_renewals", "previous_request_id", "requests", "id"),
            ("asr_request_meta", "request_id", "requests", "id"),
            ("asr_operation_slots", "request_id", "requests", "id"),
            ("project_search_scope", "request_id", "requests", "id"),
            ("lifecycle_meta", "request_id", "requests", "id"),
        )
        for source_table, source_column, target_table, target_column in optional_references:
            if source_table in broker_tables and source_column in _table_columns(broker_db, source_table):
                _require_no_orphans(
                    broker_db, source_table, source_column, target_table, target_column, label="Broker"
                )
        optional_job_references = (
            ("embed_renewals", "previous_job_id"),
            ("lifecycle_meta", "parent_job_id"),
        )
        for table, column in optional_job_references:
            if table in broker_tables and column in _table_columns(broker_db, table):
                referenced_ids.update(
                    row[0]
                    for row in broker_db.execute(
                        f'SELECT "{column}" FROM "{table}" WHERE "{column}" IS NOT NULL'
                    )
                )
        missing = referenced_ids - queue_ids
        if missing:
            raise BackupError("Broker snapshot references jobs missing from the queue snapshot")
        return {
            "queue_jobs": len(queue_ids),
            "broker_job_links": len(referenced_ids),
            "queue_schema_version": queue_version,
            "broker_schema_contract": "requests-attempts-v1",
        }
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


def _write_sha256sums(directory: Path, files: list[Path], publication_id: str) -> Path:
    lines = [f"{_sha256(path)}  {path.name}" for path in files]
    sums_path = directory / f"SHA256SUMS-{publication_id}.txt"
    _write_immutable(sums_path, ("\n".join(lines) + "\n").encode("utf-8"))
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
    if "queue_snapshot_mtime_ns" in metadata and (
        type(metadata["queue_snapshot_mtime_ns"]) is not int
        or metadata["queue_snapshot_mtime_ns"] < 0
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
    source_names: tuple[str, str] | None = None,
    queue_snapshot_mtime_ns: int | None = None,
) -> Path:
    root = backup_root.resolve(strict=True)
    queue_snapshot = _regular_file(Path(queue_snapshot), root)
    broker_snapshot = _regular_file(Path(broker_snapshot), root)
    broker_dir = root / "broker"
    if source_names is None and broker_snapshot.parent != broker_dir.resolve(strict=True):
        raise BackupError("Broker snapshot is outside the broker backup directory")
    queue_source_name, broker_source_name = source_names or (
        queue_snapshot.name,
        broker_snapshot.name,
    )
    if (
        Path(queue_source_name).name != queue_source_name
        or Path(broker_source_name).name != broker_source_name
        or queue_source_name != queue_snapshot.name
        or broker_source_name != broker_snapshot.name
    ):
        raise BackupError("Queue and broker source names are invalid")
    _validate_backup_pair(queue_snapshot, broker_snapshot)
    if not re.fullmatch(r"(?:daily|preupgrade)-[A-Za-z0-9_.-]+", Path(queue_source_name).stem):
        raise BackupError("Queue snapshot name cannot be retained safely")

    pair_root = _recovery_pair_root(root)
    final = pair_root / f"pair-{Path(queue_source_name).stem}"
    if final.exists() or final.is_symlink():
        metadata = _archive_pair_metadata(final, root)
        if (
            metadata["queue_source"] != queue_source_name
            or metadata["broker_source"] != broker_source_name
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
            "queue_source": queue_source_name,
            "broker_source": broker_source_name,
            "queue_size_bytes": queue_snapshot.stat().st_size,
            "broker_size_bytes": broker_snapshot.stat().st_size,
            "queue_sha256": _sha256(queue_snapshot),
            "broker_sha256": _sha256(broker_snapshot),
            "queue_snapshot_mtime_ns": (
                queue_snapshot_mtime_ns
                if queue_snapshot_mtime_ns is not None
                else queue_snapshot.stat().st_mtime_ns
            ),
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


def _snapshot_timestamp(name: str) -> str:
    """Return the UTC second encoded by a worker snapshot name, if present."""
    match = re.fullmatch(
        r"(?:daily|preupgrade)-([0-9]{8}T[0-9]{6}Z)-([A-Za-z0-9_.-]+)",
        Path(name).stem,
    )
    return match.group(1) if match else ""


def _preserve_previous_pair(backup_root: Path) -> Path | None:
    """Archive the freshest verifiable pair; stop before rotation on conflicts."""
    root = backup_root.resolve(strict=True)
    candidates: list[_PairCandidate] = []
    observed_files: dict[tuple[str, str], tuple[int, str]] = {}
    local_mtimes: dict[tuple[str, str, int, str, int, str], int] = {}

    def register_file(category: str, name: str, size: int, digest: str) -> None:
        key = (category, name)
        previous = observed_files.get(key)
        if previous is not None and previous != (size, digest):
            raise BackupError("Conflicting snapshot bytes exist for the same file name")
        observed_files[key] = (size, digest)

    def add_candidate(
        *,
        queue_path: Path,
        broker_path: Path | None,
        queue_name: str,
        broker_name: str,
        queue_size: int,
        queue_sha256: str,
        broker_size: int,
        broker_sha256: str,
        snapshot_mtime_ns: int | None,
        priority: int,
        name: str,
        manifest_name: str | None,
    ) -> None:
        identity = (
            queue_name,
            broker_name,
            queue_size,
            queue_sha256,
            broker_size,
            broker_sha256,
        )
        known_mtime = snapshot_mtime_ns
        if known_mtime is None:
            known_mtime = local_mtimes.get(identity)
        candidates.append(
            _PairCandidate(
                timestamp=_snapshot_timestamp(queue_name),
                snapshot_mtime_ns=known_mtime,
                priority=priority,
                name=name,
                queue_path=queue_path,
                broker_path=broker_path,
                manifest_name=manifest_name,
                queue_name=queue_name,
                broker_name=broker_name,
                queue_size=queue_size,
                queue_sha256=queue_sha256,
                broker_size=broker_size,
                broker_sha256=broker_sha256,
            )
        )

    def local_manifest_file(
        category: str, name: str, entry: dict[str, object]
    ) -> tuple[Path, int, str] | None:
        path = root / name if category == "queue" else root / "broker" / name
        if not path.exists() and not path.is_symlink():
            return None
        if path.is_symlink():
            raise BackupError("Local snapshot conflicts with backup metadata")
        resolved = _regular_file(path, root)
        size = resolved.stat().st_size
        digest = _sha256(resolved)
        expected_size = entry.get("size_bytes")
        expected_digest = entry.get("sha256")
        if (
            type(expected_size) is not int
            or not isinstance(expected_digest, str)
            or size != expected_size
            or digest != expected_digest
        ):
            raise BackupError("Local snapshot conflicts with backup metadata")
        register_file(category, name, size, digest)
        return resolved, size, digest

    for manifest_path in root.glob("manifest-*.json"):
        if manifest_path.is_symlink() or not manifest_path.is_file():
            continue
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            continue
        if not isinstance(manifest, dict) or not isinstance(manifest.get("files"), list):
            continue
        entries = manifest["files"]

        def local_entry(category: str) -> tuple[dict[str, object], str] | None:
            matches: list[tuple[dict[str, object], str]] = []
            for item in entries:
                if not isinstance(item, dict) or item.get("category") != category:
                    continue
                remote_path = item.get("remote_path")
                if not isinstance(remote_path, str):
                    continue
                parts = PurePosixPath(remote_path).parts
                if (
                    len(parts) not in {2, 3}
                    or parts[0] != category
                    or any(part in {"", ".", ".."} for part in parts)
                    or not parts[-1].endswith(".sqlite3")
                ):
                    continue
                local_name = item.get("local_name", parts[-1])
                if (
                    not isinstance(local_name, str)
                    or Path(local_name).name != local_name
                    or local_name != parts[-1]
                ):
                    continue
                if category == "queue" and not local_name.startswith(("daily-", "preupgrade-")):
                    continue
                matches.append((item, local_name))
            return matches[0] if len(matches) == 1 else None

        queue_entry = local_entry("queue")
        broker_entry = local_entry("broker")
        if queue_entry is None or broker_entry is None:
            continue
        queue_file_entry, queue_name = queue_entry
        broker_file_entry, broker_name = broker_entry
        queue_file = local_manifest_file("queue", queue_name, queue_file_entry)
        broker_file = local_manifest_file("broker", broker_name, broker_file_entry)
        if queue_file is None or broker_file is None:
            continue
        queue_path, queue_size, queue_digest = queue_file
        broker_path, broker_size, broker_digest = broker_file
        try:
            _validate_backup_pair(queue_path, broker_path)
        except (BackupError, OSError, sqlite3.Error):
            continue
        identity = (
            queue_name,
            broker_name,
            queue_size,
            queue_digest,
            broker_size,
            broker_digest,
        )
        queue_mtime = queue_path.stat().st_mtime_ns
        local_mtimes[identity] = queue_mtime
        add_candidate(
            queue_path=queue_path,
            broker_path=broker_path,
            queue_name=queue_name,
            broker_name=broker_name,
            queue_size=queue_size,
            queue_sha256=queue_digest,
            broker_size=broker_size,
            broker_sha256=broker_digest,
            snapshot_mtime_ns=queue_mtime,
            priority=3,
            name=queue_name,
            manifest_name=manifest_path.name,
        )

    # A failure can happen after both snapshots exist but before manifest creation.
    for queue_path in [*root.glob("daily-*.sqlite3"), *root.glob("preupgrade-*.sqlite3")]:
        if queue_path.is_symlink():
            raise BackupError("Local queue snapshot is unsafe")
        if not queue_path.is_file():
            continue
        queue_path = _regular_file(queue_path, root)
        queue_size = queue_path.stat().st_size
        queue_digest = _sha256(queue_path)
        register_file("queue", queue_path.name, queue_size, queue_digest)
        broker_path = root / "broker" / f"{queue_path.stem}-requests.sqlite3"
        if not broker_path.exists() and not broker_path.is_symlink():
            continue
        if broker_path.is_symlink():
            raise BackupError("Local broker snapshot is unsafe")
        broker_path = _regular_file(broker_path, root)
        broker_size = broker_path.stat().st_size
        broker_digest = _sha256(broker_path)
        register_file("broker", broker_path.name, broker_size, broker_digest)
        try:
            _validate_backup_pair(queue_path, broker_path)
        except (BackupError, OSError, sqlite3.Error):
            continue
        identity = (
            queue_path.name,
            broker_path.name,
            queue_size,
            queue_digest,
            broker_size,
            broker_digest,
        )
        queue_mtime = queue_path.stat().st_mtime_ns
        local_mtimes[identity] = queue_mtime
        add_candidate(
            queue_path=queue_path,
            broker_path=broker_path,
            queue_name=queue_path.name,
            broker_name=broker_path.name,
            queue_size=queue_size,
            queue_sha256=queue_digest,
            broker_size=broker_size,
            broker_sha256=broker_digest,
            snapshot_mtime_ns=queue_mtime,
            priority=2,
            name=queue_path.name,
            manifest_name=None,
        )

    pair_root = root / RECOVERY_PAIRS_DIRECTORY
    if pair_root.exists() and pair_root.is_symlink():
        raise BackupError("Recovery-pair directory is unsafe; refusing snapshot rotation")
    if pair_root.exists():
        for pair_dir in pair_root.iterdir():
            if not pair_dir.name.startswith("pair-"):
                continue
            if pair_dir.is_symlink():
                raise BackupError("Recovery archive is unsafe; refusing snapshot rotation")
            try:
                metadata = _archive_pair_metadata(pair_dir, root)
            except BackupError:
                raise BackupError(
                    "Recovery archive could not be verified; refusing snapshot rotation"
                ) from None
            queue_name = str(metadata["queue_source"])
            broker_name = str(metadata["broker_source"])
            queue_size = int(metadata["queue_size_bytes"])
            queue_digest = str(metadata["queue_sha256"])
            broker_size = int(metadata["broker_size_bytes"])
            broker_digest = str(metadata["broker_sha256"])
            register_file("queue", queue_name, queue_size, queue_digest)
            register_file("broker", broker_name, broker_size, broker_digest)
            captured_mtime = metadata.get("queue_snapshot_mtime_ns")
            add_candidate(
                queue_path=pair_dir,
                broker_path=None,
                queue_name=queue_name,
                broker_name=broker_name,
                queue_size=queue_size,
                queue_sha256=queue_digest,
                broker_size=broker_size,
                broker_sha256=broker_digest,
                snapshot_mtime_ns=(captured_mtime if type(captured_mtime) is int else None),
                priority=1,
                name=pair_dir.name,
                manifest_name=None,
            )

    if not candidates:
        return None
    newest_timestamp = max(candidate.timestamp for candidate in candidates)
    newest = [candidate for candidate in candidates if candidate.timestamp == newest_timestamp]
    groups: dict[tuple[str, str, int, str, int, str], list[_PairCandidate]] = {}
    for candidate in newest:
        groups.setdefault(candidate.identity, []).append(candidate)
    ranked_groups: list[tuple[int | None, _PairCandidate]] = []
    for group in groups.values():
        known_mtimes = [
            candidate.snapshot_mtime_ns
            for candidate in group
            if candidate.snapshot_mtime_ns is not None
        ]
        group_mtime = max(known_mtimes) if known_mtimes else None
        representative = max(group, key=lambda candidate: candidate.priority)
        ranked_groups.append((group_mtime, representative))
    if len(ranked_groups) > 1:
        if any(mtime is None for mtime, _ in ranked_groups):
            raise BackupError("Snapshot pair generation is ambiguous; refusing rotation")
        newest_mtime = max(mtime for mtime, _ in ranked_groups if mtime is not None)
        winners = [candidate for mtime, candidate in ranked_groups if mtime == newest_mtime]
        if len(winners) != 1:
            raise BackupError("Snapshot pair generation is ambiguous; refusing rotation")
        selected = winners[0]
    else:
        selected = ranked_groups[0][1]
    if selected.broker_path is None:
        return selected.queue_path
    return _archive_pair(
        root,
        selected.queue_path,
        selected.broker_path,
        publication_verified=False,
        manifest_name=selected.manifest_name,
        source_names=(selected.queue_name, selected.broker_name),
        queue_snapshot_mtime_ns=selected.snapshot_mtime_ns,
    )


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
    created = now or datetime.now(timezone.utc)
    if created.tzinfo is None:
        raise BackupError("Manifest timestamp must include a timezone")
    stamp = created.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    publication_id = f"{stamp}-{uuid.uuid4().hex}"
    recovery_warnings: list[str] = []
    recovery_pair_name: str | None = None
    pruned_broker_snapshots = 0
    manifest_path = backup_root / f"manifest-{publication_id}.json"
    files: list[dict[str, object]] = []
    frozen_by_category: dict[str, list[_FrozenInput]] = {}

    with tempfile.TemporaryDirectory(prefix=".publish-", dir=backup_root) as stage_name:
        stage_root = Path(stage_name)
        frozen_root = stage_root / "frozen"
        stage = stage_root / "tree"
        for category, inputs in (
            ("queue", queue_files),
            ("broker", broker_files),
            ("knowledge", knowledge_files),
        ):
            frozen_by_category[category] = [
                _copy_frozen_input(
                    source,
                    frozen_root / category / publication_id / source.name,
                    backup_root,
                )
                for source in inputs
            ]
        all_frozen = [item for group in frozen_by_category.values() for item in group]
        queue_frozen = frozen_by_category["queue"]
        broker_frozen = frozen_by_category["broker"]
        if len(queue_frozen) != 1 or len(broker_frozen) != 1:
            raise BackupError("Queue and broker snapshot pair is incomplete")
        _validate_backup_pair(queue_frozen[0].staged, broker_frozen[0].staged)
        _verify_frozen_inputs(all_frozen)

        queue_sums = _write_sha256sums(
            backup_root, [item.staged for item in frozen_by_category["queue"]], publication_id
        )
        broker_sums = _write_sha256sums(
            backup_root / "broker",
            [item.staged for item in frozen_by_category["broker"]],
            publication_id,
        )
        knowledge_sums = _write_sha256sums(
            backup_root / "knowledge",
            [item.staged for item in frozen_by_category["knowledge"]],
            publication_id,
        )

        category_objects = (
            ("queue", frozen_by_category["queue"], queue_sums),
            ("broker", frozen_by_category["broker"], broker_sums),
            ("knowledge", frozen_by_category["knowledge"], knowledge_sums),
        )
        for category, frozen_files, sums in category_objects:
            for item in frozen_files:
                files.append(
                    {
                        "category": category,
                        "remote_path": f"{category}/{publication_id}/{item.staged.name}",
                        "local_name": item.staged.name,
                        "sha256": item.sha256,
                        "size_bytes": item.size_bytes,
                    }
                )
            files.append(
                {
                    "category": category,
                    "remote_path": f"{category}/{publication_id}/{sums.name}",
                    "local_name": sums.name,
                    "sha256": _sha256(sums),
                    "size_bytes": sums.stat().st_size,
                }
            )
        manifest = {
            "format_version": 1,
            "created_at": created.astimezone(timezone.utc).isoformat(),
            "destination_backend": destination.name,
            "files": files,
        }
        manifest_bytes = (json.dumps(manifest, ensure_ascii=False, indent=2) + "\n").encode(
            "utf-8"
        )
        _write_immutable(manifest_path, manifest_bytes)

        for category, frozen_files, sums in category_objects:
            for item in frozen_files:
                _stage_link(
                    item.staged,
                    stage / category / publication_id / item.staged.name,
                )
            _stage_link(sums, stage / category / publication_id / sums.name)
        _stage_link(manifest_path, stage / "manifests" / manifest_path.name)
        _verify_frozen_inputs(all_frozen)
        _verify_staged_objects(stage, files)
        if (stage / "manifests" / manifest_path.name).read_bytes() != manifest_bytes:
            raise BackupError("Prepared backup manifest changed before publication")
        destination.publish_and_verify(stage)
        _verify_staged_objects(stage, files)
        if (stage / "manifests" / manifest_path.name).read_bytes() != manifest_bytes:
            raise BackupError("Published backup manifest changed during transfer")

        # Archive the same frozen queue/broker bytes that the manifest describes.
        # Local retention failures do not invalidate a verified remote publication.
        try:
            recovery_pair = _archive_pair(
                backup_root,
                queue_frozen[0].staged,
                broker_frozen[0].staged,
                publication_verified=True,
                manifest_name=manifest_path.name,
                source_names=(queue_files[0].name, broker_files[0].name),
                queue_snapshot_mtime_ns=queue_frozen[0].source_signature[3],
            )
            recovery_pair_name = recovery_pair.name
            pruned_broker_snapshots = _prune_recovery_pairs(
                backup_root, warnings=recovery_warnings
            )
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
