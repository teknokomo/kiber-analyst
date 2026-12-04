"""Transactional document revision import from the private upload area."""

from __future__ import annotations

import errno
import hashlib
import json
import os
import re
import stat
import sys
import uuid
from pathlib import Path, PurePosixPath
from typing import Any

from kiber_analyst.config_paths import config_path, data_dir
from kiber_analyst.document_extract import (
    DocumentExtractionError,
    extract_document,
)
from kiber_analyst.document_quota import (
    DocumentQuotaError,
    publication_guard,
)
from kiber_analyst.document_quota import (
    load_policy as load_quota_policy,
)
from kiber_analyst.document_quota import (
    release as release_quota,
)
from kiber_analyst.document_quota import (
    reserve as reserve_quota,
)
from kiber_analyst.document_sandbox import MAX_WORKER_FILE_BYTES
from kiber_analyst.load import _connect, _required_env
from kiber_analyst.project_access import has_project_access, valid_principal
from kiber_analyst.project_catalog import read_project_access_policy

PROJECT_RE = re.compile(r"[a-z0-9][a-z0-9-]{0,62}\Z")
DOCUMENT_EXTERNAL_ID_RE = re.compile(r"[a-z0-9][a-z0-9._-]{0,62}\Z")
DOCUMENT_SOURCE_RE = re.compile(r"document:([a-z0-9][a-z0-9._-]{0,62})\Z")
SHA256_RE = re.compile(r"[0-9a-f]{64}\Z")
PARAMETERS = {"max_segment_chars": 4_000, "pdf_mode": "plain", "format_contract": 1}
PARAMETERS_SHA256 = hashlib.sha256(
    json.dumps(PARAMETERS, sort_keys=True, separators=(",", ":")).encode("utf-8")
).hexdigest()
STORAGE_WRITE_STAGES = frozenset({
    "target_directory", "temporary_directory", "source_open", "source_stat",
    "temporary_open", "source_read",
    "temporary_write", "temporary_fsync", "source_verify", "target_close",
    "source_close", "publish_link", "temporary_unlink", "directory_open",
    "directory_fsync", "cleanup_unlink",
})


def _storage_write_error(stage: str, exc: OSError) -> DocumentImportError:
    error_code = errno.errorcode.get(exc.errno, "UNKNOWN") if type(exc.errno) is int else "UNKNOWN"
    return DocumentImportError(
        "STORAGE_WRITE_FAILED",
        "Immutable document could not be stored",
        diagnostic={"stage": stage, "errno": error_code},
    )


class DocumentImportError(ValueError):
    """Safe, stable document import error."""

    def __init__(self, code: str, message: str, *, diagnostic: dict[str, str] | None = None):
        super().__init__(message)
        self.code = code
        self.diagnostic = None
        if isinstance(diagnostic, dict):
            stage = diagnostic.get("stage")
            error_code = diagnostic.get("errno")
            if (
                stage in STORAGE_WRITE_STAGES
                and isinstance(error_code, str)
                and re.fullmatch(r"[A-Z][A-Z0-9_]{0,31}", error_code)
            ):
                self.diagnostic = {"stage": stage, "errno": error_code}


class _DryRunRollback(Exception):
    """Internal signal after a complete document DB path has been exercised."""


def _source_external_id(source_id: str) -> str:
    match = DOCUMENT_SOURCE_RE.fullmatch(source_id) if isinstance(source_id, str) else None
    if match is None:
        raise DocumentImportError("INVALID_SOURCE_ID", "Document source ID is invalid")
    value = match.group(1)
    if DOCUMENT_EXTERNAL_ID_RE.fullmatch(value) is None:
        raise DocumentImportError("INVALID_SOURCE_ID", "Document source ID is invalid")
    return value


def _ensure_private_directory(
    path: Path, *, root: Path, diagnostic_stage: str,
) -> None:
    """Create a private directory chain without following symlinks."""
    try:
        anchor = root.resolve(strict=True)
        if not stat.S_ISDIR(anchor.lstat().st_mode):
            raise DocumentImportError("UNSAFE_STORAGE_DIRECTORY", "Document storage root is unsafe")
        target = Path(os.path.abspath(path))
        relative = target.relative_to(anchor)
        current = anchor
        for component in relative.parts:
            current = current / component
            try:
                current.mkdir(mode=0o700)
            except FileExistsError:
                pass
            info = current.lstat()
            if (
                not stat.S_ISDIR(info.st_mode)
                or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) & 0o077
            ):
                raise DocumentImportError(
                    "UNSAFE_STORAGE_DIRECTORY", "Document storage permissions are unsafe"
                )
    except OSError as exc:
        raise _storage_write_error(diagnostic_stage, exc) from None
    except ValueError as exc:
        raise DocumentImportError("UNSAFE_STORAGE_DIRECTORY", "Document storage path is unsafe") from exc


def _safe_upload_path(path: Path, root: Path) -> Path:
    try:
        upload_root = root.resolve(strict=True) / "document-uploads"
        upload_info = upload_root.lstat()
        if (
            not stat.S_ISDIR(upload_info.st_mode)
            or upload_info.st_uid != os.geteuid()
            or stat.S_IMODE(upload_info.st_mode) & 0o077
        ):
            raise DocumentImportError("UNSAFE_UPLOAD_PATH", "Upload directory is unsafe")
        candidate = Path(os.path.abspath(path))
        relative = candidate.relative_to(upload_root)
        current = upload_root
        for component in relative.parts[:-1]:
            current = current / component
            parent_info = current.lstat()
            if (
                not stat.S_ISDIR(parent_info.st_mode)
                or parent_info.st_uid != os.geteuid()
                or stat.S_IMODE(parent_info.st_mode) & 0o077
            ):
                raise DocumentImportError("UNSAFE_UPLOAD_PATH", "Upload path contains an unsafe directory")
        info = candidate.lstat()
    except DocumentImportError:
        raise
    except (OSError, RuntimeError) as exc:
        raise DocumentImportError("UPLOAD_NOT_FOUND", "Uploaded document is unavailable") from exc
    except ValueError as exc:
        raise DocumentImportError("UNSAFE_UPLOAD_PATH", "Upload must be inside document-uploads") from exc
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_uid != os.geteuid()
        or info.st_nlink != 1
        or stat.S_IMODE(info.st_mode) & 0o077
    ):
        raise DocumentImportError("UNSAFE_UPLOAD_PATH", "Upload must be a regular file in document-uploads")
    return candidate


def _hash_path(path: Path) -> tuple[str, int, os.stat_result]:
    try:
        before = path.lstat()
        if not stat.S_ISREG(before.st_mode):
            raise DocumentImportError("UNSAFE_UPLOAD_PATH", "Upload must be a regular file")
        descriptor = os.open(
            path,
            os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0)
            | getattr(os, "O_NONBLOCK", 0),
        )
    except DocumentImportError:
        raise
    except OSError as exc:
        raise DocumentImportError("UPLOAD_NOT_FOUND", "Uploaded document is unavailable") from exc
    try:
        initial = os.fstat(descriptor)
        if (
            not stat.S_ISREG(initial.st_mode)
            or initial.st_nlink != 1
            or (before.st_dev, before.st_ino, before.st_nlink)
            != (initial.st_dev, initial.st_ino, initial.st_nlink)
        ):
            raise DocumentImportError("SOURCE_CHANGED", "Uploaded document changed while opening")
        if initial.st_size > 4_000_000_000:
            raise DocumentImportError("FILE_TOO_LARGE", "Document exceeds the supported file limit")
        digest = hashlib.sha256()
        size = 0
        while True:
            chunk = os.read(descriptor, 1024 * 1024)
            if not chunk:
                break
            size += len(chunk)
            digest.update(chunk)
        after = os.fstat(descriptor)
        if (
            (initial.st_dev, initial.st_ino, initial.st_size)
            != (after.st_dev, after.st_ino, after.st_size)
            or initial.st_nlink != after.st_nlink
            or initial.st_mtime_ns != after.st_mtime_ns
            or initial.st_ctime_ns != after.st_ctime_ns
            or size != initial.st_size
        ):
            raise DocumentImportError("SOURCE_CHANGED", "Uploaded document changed while reading")
        return digest.hexdigest(), size, initial
    finally:
        os.close(descriptor)


def _copy_immutable(
    source: Path,
    target: Path,
    *,
    root: Path,
    expected_sha256: str,
    expected_size: int,
    temporary_path: Path | None = None,
) -> bool:
    """Create a create-only object from one verified file snapshot."""
    source_fd = -1
    target_fd = -1
    temporary = temporary_path or target.with_name(f".{target.name}.{uuid.uuid4().hex}.partial")
    created = False
    digest = hashlib.sha256()
    size = 0
    stage = "target_directory"
    try:
        _ensure_private_directory(target.parent, root=root, diagnostic_stage=stage)
        stage = "temporary_directory"
        _ensure_private_directory(temporary.parent, root=root, diagnostic_stage=stage)
        stage = "source_open"
        source_fd = os.open(
            source,
            os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0)
            | getattr(os, "O_NONBLOCK", 0),
        )
        stage = "source_stat"
        source_before = os.fstat(source_fd)
        if not stat.S_ISREG(source_before.st_mode) or source_before.st_nlink != 1:
            raise DocumentImportError("UNSAFE_UPLOAD_PATH", "Upload must be a regular file")
        stage = "temporary_open"
        target_fd = os.open(
            temporary,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
            | getattr(os, "O_CLOEXEC", 0),
            0o600,
        )
        while True:
            stage = "source_read"
            chunk = os.read(source_fd, 1024 * 1024)
            if not chunk:
                break
            size += len(chunk)
            digest.update(chunk)
            view = memoryview(chunk)
            while view:
                stage = "temporary_write"
                written = os.write(target_fd, view)
                view = view[written:]
        stage = "temporary_fsync"
        os.fsync(target_fd)
        stage = "source_verify"
        source_after = os.fstat(source_fd)
        if (
            (source_before.st_dev, source_before.st_ino, source_before.st_size)
            != (source_after.st_dev, source_after.st_ino, source_after.st_size)
            or source_before.st_mtime_ns != source_after.st_mtime_ns
            or source_before.st_ctime_ns != source_after.st_ctime_ns
            or size != expected_size
            or digest.hexdigest() != expected_sha256
        ):
            raise DocumentImportError("SOURCE_CHANGED", "Uploaded document changed before storage")
        descriptor, target_fd = target_fd, -1
        stage = "target_close"
        os.close(descriptor)
        existing = False
        try:
            # A quota scan validates link counts in each active workspace.
            # Keep the temporary work/store hardlink window inside the same
            # cross-process lock used by those scans.
            with publication_guard(root):
                try:
                    stage = "publish_link"
                    os.link(temporary, target, follow_symlinks=False)
                    created = True
                except FileExistsError:
                    existing = True
                stage = "temporary_unlink"
                temporary.unlink()
                for directory in {temporary.parent, target.parent}:
                    stage = "directory_open"
                    parent_fd = os.open(
                        directory,
                        os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
                        | getattr(os, "O_NOFOLLOW", 0),
                    )
                    try:
                        stage = "directory_fsync"
                        os.fsync(parent_fd)
                    finally:
                        os.close(parent_fd)
        except DocumentQuotaError as exc:
            raise DocumentImportError(
                exc.code, "Document storage publication is temporarily unavailable"
            ) from exc
        if existing:
            actual_hash, actual_size, _ = _hash_path(target)
            if actual_hash != expected_sha256 or actual_size != expected_size:
                raise DocumentImportError("STORAGE_CONFLICT", "Immutable document object conflicts")
        return created
    except DocumentImportError:
        raise
    except OSError as exc:
        raise _storage_write_error(stage, exc) from None
    finally:
        cleanup_failure: tuple[str, OSError] | None = None
        if target_fd >= 0:
            descriptor, target_fd = target_fd, -1
            try:
                os.close(descriptor)
            except OSError as exc:
                cleanup_failure = ("target_close", exc)
        if source_fd >= 0:
            descriptor, source_fd = source_fd, -1
            try:
                os.close(descriptor)
            except OSError as exc:
                if cleanup_failure is None:
                    cleanup_failure = ("source_close", exc)
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
        except OSError as exc:
            if cleanup_failure is None:
                cleanup_failure = ("cleanup_unlink", exc)
        if cleanup_failure is not None and sys.exception() is None:
            cleanup_stage, cleanup_error = cleanup_failure
            raise _storage_write_error(cleanup_stage, cleanup_error) from None


def _object_path(root: Path, storage_key: str) -> Path:
    """Resolve only a relative, non-symlink object beneath document-store."""
    key = PurePosixPath(storage_key) if isinstance(storage_key, str) else None
    if (
        key is None or key.is_absolute() or not key.parts
        or any(part in {"", ".", ".."} for part in key.parts)
        or "\\" in storage_key
    ):
        raise DocumentImportError("STORAGE_KEY_INVALID", "Stored document path is invalid")
    base = root / "document-store"
    try:
        base_info = base.lstat()
        if (
            not stat.S_ISDIR(base_info.st_mode)
            or base_info.st_uid != os.geteuid()
            or stat.S_IMODE(base_info.st_mode) & 0o077
        ):
            raise DocumentImportError("UNSAFE_STORAGE_DIRECTORY", "Document storage directory is unsafe")
        current = base
        for component in key.parts[:-1]:
            current = current / component
            directory_info = current.lstat()
            if (
                not stat.S_ISDIR(directory_info.st_mode)
                or directory_info.st_uid != os.geteuid()
                or stat.S_IMODE(directory_info.st_mode) & 0o077
            ):
                raise DocumentImportError("STORAGE_OBJECT_INVALID", "Stored document is unavailable")
        target = current / key.parts[-1]
        info = target.lstat()
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.geteuid()
            or info.st_nlink != 1
            or stat.S_IMODE(info.st_mode) & 0o077
        ):
            raise DocumentImportError("STORAGE_OBJECT_INVALID", "Stored document is unavailable")
        return target
    except DocumentImportError:
        raise
    except OSError as exc:
        raise DocumentImportError("STORAGE_OBJECT_MISSING", "Stored document is unavailable") from exc


def _verify_object(root: Path, storage_key: str, expected_sha256: str, expected_size: int) -> Path:
    target = _object_path(root, storage_key)
    actual_hash, actual_size, _ = _hash_path(target)
    if actual_hash != expected_sha256 or actual_size != expected_size:
        raise DocumentImportError("STORAGE_OBJECT_MISMATCH", "Stored document failed integrity checks")
    return target


def _unlink_created_object(path: Path) -> None:
    """Remove only an object created by this call, then sync its directory."""
    try:
        path.unlink()
        parent_fd = os.open(
            path.parent,
            os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0),
        )
        try:
            os.fsync(parent_fd)
        finally:
            os.close(parent_fd)
    except FileNotFoundError:
        return
    except OSError as exc:
        raise DocumentImportError("STORAGE_CLEANUP_FAILED", "Temporary document cleanup failed") from exc


def _project_counts(conn: Any, project: str, source_external_id: str) -> dict[str, int]:
    row = conn.execute(
        """WITH scoped_source AS (
             SELECT s.id FROM sources s JOIN projects p ON p.id=s.project_id
             WHERE p.slug=%s AND s.kind='document' AND s.external_id=%s
           ), scoped_document AS (
             SELECT d.id FROM documents d JOIN scoped_source s ON s.id=d.source_id
           ), scoped_versions AS (
             SELECT v.id FROM document_versions v JOIN scoped_document d ON d.id=v.document_id
           ), scoped_extractions AS (
             SELECT e.id FROM document_extractions e JOIN scoped_versions v ON v.id=e.version_id
           )
           SELECT (SELECT count(*) FROM scoped_source),
                  (SELECT count(*) FROM scoped_document),
                  (SELECT count(*) FROM scoped_versions),
                  (SELECT count(*) FROM scoped_extractions),
                  (SELECT count(*) FROM document_segments s JOIN scoped_extractions e
                    ON e.id=s.extraction_id),
                  (SELECT count(*) FROM document_status_events s JOIN scoped_versions v
                    ON v.id=s.version_id),
                  (SELECT count(*) FROM document_heads h JOIN scoped_document d
                    ON d.id=h.document_id),
                  (SELECT count(*) FROM document_extraction_heads h JOIN scoped_versions v
                    ON v.id=h.version_id)""",
        (project, source_external_id),
    ).fetchone()
    return dict(zip(
        ("sources", "documents", "versions", "extractions", "segments", "status_events",
         "document_heads", "extraction_heads"),
        (int(value) for value in row),
        strict=True,
    ))


def _insert_segments(
    cursor: Any,
    extraction_id: str,
    path: Path,
    *,
    expected_text_sha256: str,
) -> int:
    count = 0
    text_digest = hashlib.sha256()
    batch: list[tuple[Any, ...]] = []
    with path.open("rb") as stream:
        while True:
            line = stream.readline(65_537)
            if not line:
                break
            if len(line) > 65_536 or not line.endswith(b"\n"):
                raise DocumentImportError("EXTRACTION_ARTIFACT_INVALID", "Extraction artifact row is too large")
            try:
                item = json.loads(line)
            except (UnicodeDecodeError, json.JSONDecodeError):
                raise DocumentImportError("EXTRACTION_ARTIFACT_INVALID", "Extraction artifact is invalid") from None
            text = item.get("text") if isinstance(item, dict) else None
            locator = item.get("locator") if isinstance(item, dict) else None
            content_hash = item.get("content_hash") if isinstance(item, dict) else None
            seq = item.get("seq") if isinstance(item, dict) else None
            if (
                type(seq) is not int or seq != count or not isinstance(text, str)
                or not isinstance(locator, dict) or not isinstance(content_hash, str)
                or SHA256_RE.fullmatch(content_hash) is None
                or hashlib.sha256(text.encode("utf-8")).hexdigest() != content_hash
            ):
                raise DocumentImportError("EXTRACTION_ARTIFACT_INVALID", "Extraction artifact integrity check failed")
            batch.append((extraction_id, seq, text, content_hash, json.dumps(locator, ensure_ascii=False)))
            text_bytes = text.encode("utf-8")
            text_digest.update(len(text_bytes).to_bytes(8, "big"))
            text_digest.update(text_bytes)
            count += 1
            if len(batch) >= 500:
                cursor.executemany(
                    "INSERT INTO document_segments(extraction_id,seq,text,content_hash,locator) "
                    "VALUES (%s::uuid,%s,%s,%s,%s::jsonb)",
                    batch,
                )
                batch.clear()
    if batch:
        cursor.executemany(
            "INSERT INTO document_segments(extraction_id,seq,text,content_hash,locator) "
            "VALUES (%s::uuid,%s,%s,%s,%s::jsonb)",
            batch,
        )
    if text_digest.hexdigest() != expected_text_sha256:
        raise DocumentImportError("EXTRACTION_ARTIFACT_INVALID", "Extraction artifact checksum does not match")
    return count


def ingest_document(
    upload_path: Path,
    *,
    project: str,
    source_id: str,
    title: str,
    principal: str,
    dry_run: bool = False,
    env_path: Path | None = None,
    data_root: Path | None = None,
) -> dict[str, Any]:
    """Register or revise one logical document from a private upload.

    The original is copied to a source- and version-scoped immutable object.
    Text extraction rows and version pointers are committed atomically.
    """
    external_id = _source_external_id(source_id)
    if not isinstance(project, str) or PROJECT_RE.fullmatch(project) is None:
        raise DocumentImportError("INVALID_PROJECT", "Project slug is invalid")
    if not valid_principal(principal):
        raise DocumentImportError("INVALID_PRINCIPAL", "Project principal is invalid")
    if not isinstance(title, str) or not title.strip() or len(title) > 300:
        raise DocumentImportError("INVALID_TITLE", "Document title must contain 1..300 characters")
    if any(ord(char) < 32 or ord(char) == 127 for char in title):
        raise DocumentImportError("INVALID_TITLE", "Document title contains control characters")
    try:
        root = (data_root or data_dir()).resolve(strict=True)
    except OSError as exc:
        raise DocumentImportError("STORAGE_UNAVAILABLE", "Document storage is unavailable") from exc
    safe_upload = _safe_upload_path(upload_path, root)
    source_sha256, source_size, _source_stat = _hash_path(safe_upload)
    work_root = root / "document-work"
    work_dir = work_root / uuid.uuid4().hex
    extraction_path = work_dir / "segments.jsonl"
    workspace_reservation_id: str | None = None
    quota_reservation_id: str | None = None
    try:
        try:
            quota_policy = load_quota_policy(root)
            workspace_reservation_id = reserve_quota(
                root,
                MAX_WORKER_FILE_BYTES + source_size,
                storage_limit_bytes=quota_policy["storage_limit_bytes"],
                min_free_bytes=quota_policy["min_free_bytes"],
                excluded_paths=[],
                cleanup_paths=[work_dir.relative_to(root).as_posix()],
            )
        except DocumentQuotaError as exc:
            raise DocumentImportError(
                exc.code, "Document storage quota is unavailable or exhausted"
            ) from exc
        _ensure_private_directory(
            work_dir, root=root, diagnostic_stage="temporary_directory",
        )
        extraction = extract_document(
            safe_upload,
            extraction_path,
            expected_sha256=source_sha256,
            expected_size_bytes=source_size,
        )
        policy_path = config_path("project-access.json")
        policy = read_project_access_policy(policy_path)
        try:
            db_config = _required_env(env_path or config_path("knowledge.conf"))
            conn = _connect(db_config)
        except Exception as exc:
            raise DocumentImportError("DATABASE_UNAVAILABLE", "Knowledge database is unavailable") from exc

        storage_created = False
        object_path: Path | None = None
        lock_acquired = False
        params_sha = PARAMETERS_SHA256
        try:
            lock_key = f"{project}:{external_id}"
            lock_acquired = bool(conn.execute(
                "SELECT pg_try_advisory_lock(hashtextextended(%s, 0))",
                (f"kiber-document-import:{lock_key}",),
            ).fetchone()[0])
            if not lock_acquired:
                raise DocumentImportError("DOCUMENT_IMPORT_BUSY", "Document is already being updated")
            conn.commit()

            with conn.transaction():
                if not has_project_access(
                    conn, principal=principal, project=project,
                    minimum_role="manager", policy=policy,
                ):
                    raise DocumentImportError("PROJECT_NOT_ALLOWED", "Project was not found")
                project_row = conn.execute(
                    "SELECT id FROM projects WHERE slug=%s", (project,),
                ).fetchone()
                if project_row is None:
                    raise DocumentImportError("PROJECT_NOT_ALLOWED", "Project was not found")
                project_uuid = str(project_row[0])
                source_row = conn.execute(
                    "SELECT id,title FROM sources WHERE project_id=%s::uuid AND kind='document' "
                    "AND external_id=%s",
                    (project_uuid, external_id),
                ).fetchone()
                if source_row is None:
                    source_uuid = None
                    document_uuid = None
                else:
                    source_uuid = str(source_row[0])
                    document_row = conn.execute(
                        "SELECT id,meta->>'kiber_document' FROM documents WHERE source_id=%s::uuid "
                        "AND doc_type='report' AND meta->>'kiber_document'='true'",
                        (source_uuid,),
                    ).fetchone()
                    if document_row is None:
                        raise DocumentImportError("SOURCE_CONFLICT", "Source is not a managed document")
                    document_uuid = str(document_row[0])
                existing_version = None
                if document_uuid is not None:
                    existing_version = conn.execute(
                        "SELECT id,version_number,storage_key,original_size_bytes,media_type "
                        "FROM document_versions "
                        "WHERE document_id=%s::uuid AND original_sha256=%s",
                        (document_uuid, source_sha256),
                    ).fetchone()
                if existing_version is not None:
                    version_uuid = str(existing_version[0])
                    version_number = int(existing_version[1])
                    storage_key = str(existing_version[2])
                    if int(existing_version[3]) != source_size:
                        raise DocumentImportError("SOURCE_REVISION_CONFLICT", "Document revision metadata conflicts")
                    if existing_version[4] != extraction["media_type"]:
                        raise DocumentImportError("SOURCE_REVISION_CONFLICT", "Document media type conflicts")
                    _verify_object(root, storage_key, source_sha256, source_size)
                    extraction_row = conn.execute(
                        "SELECT id,extraction_number,status,segment_count,incomplete FROM document_extractions "
                        "WHERE version_id=%s::uuid AND parser_name=%s AND parser_version=%s "
                        "AND parameters_sha256=%s",
                        (version_uuid, extraction["parser_name"], extraction["parser_version"], params_sha),
                    ).fetchone()
                    if extraction_row is not None:
                        old_incomplete = extraction_row[4]
                        if isinstance(old_incomplete, str):
                            try:
                                old_incomplete = json.loads(old_incomplete)
                            except json.JSONDecodeError:
                                old_incomplete = []
                        if not isinstance(old_incomplete, list):
                            old_incomplete = []
                        head = conn.execute(
                            "SELECT version_id FROM document_heads WHERE document_id=%s::uuid",
                            (document_uuid,),
                        ).fetchone()
                        reactivate = head is None or str(head[0]) != version_uuid
                        if dry_run:
                            status = "dry_run"
                        elif reactivate:
                            conn.execute(
                                "INSERT INTO document_heads(document_id,version_id) "
                                "VALUES (%s::uuid,%s::uuid) ON CONFLICT (document_id) "
                                "DO UPDATE SET version_id=EXCLUDED.version_id,updated_at=now()",
                                (document_uuid, version_uuid),
                            )
                            conn.execute(
                                "INSERT INTO document_extraction_heads(version_id,extraction_id) "
                                "VALUES (%s::uuid,%s::uuid) ON CONFLICT (version_id) "
                                "DO UPDATE SET extraction_id=EXCLUDED.extraction_id,updated_at=now()",
                                (version_uuid, extraction_row[0]),
                            )
                            status = "reactivated"
                        else:
                            status = "partial" if extraction_row[2] == "partial" else "idempotent"
                        return {
                            "status": status,
                            "project": project,
                            "source_id": source_id,
                            "document_id": document_uuid,
                            "version_id": version_uuid,
                            "version": version_number,
                            "extraction_id": str(extraction_row[0]),
                            "extraction_version": int(extraction_row[1]),
                            "extraction_status": extraction_row[2],
                            "segments": int(extraction_row[3]),
                            "incomplete": old_incomplete,
                            "incomplete_count": len(old_incomplete),
                            "original_sha256": source_sha256,
                            "original_size_bytes": source_size,
                            "dry_run": dry_run,
                            "rollback_confirmed": True if dry_run else None,
                            "reactivated": reactivate and not dry_run,
                            "would_reactivate": reactivate if dry_run else False,
                        }
                else:
                    version_uuid = str(uuid.uuid4())
                    version_number = 1 if document_uuid is None else int(
                        conn.execute(
                            "SELECT coalesce(max(version_number),0)+1 FROM document_versions "
                            "WHERE document_id=%s::uuid", (document_uuid,),
                        ).fetchone()[0]
                    )
                    storage_key = f"{project_uuid}/{source_uuid or 'pending'}/{version_uuid}.blob"
                extraction_number = int(conn.execute(
                    "SELECT coalesce(max(extraction_number),0)+1 FROM document_extractions "
                    "WHERE version_id=%s::uuid", (version_uuid,),
                ).fetchone()[0])
                counts_before = _project_counts(conn, project, external_id)

            if existing_version is None:
                # Resolve source identity without creating rows until the final transaction.
                if source_uuid is None:
                    source_uuid = str(uuid.uuid4())
                    storage_key = f"{project_uuid}/{source_uuid}/{version_uuid}.blob"
                object_path = root / "document-store" / storage_key
                temporary_object = work_dir / f"original-{uuid.uuid4().hex}.partial"
                try:
                    quota_reservation_id = reserve_quota(
                        root,
                        source_size,
                        storage_limit_bytes=quota_policy["storage_limit_bytes"],
                        min_free_bytes=quota_policy["min_free_bytes"],
                        excluded_paths=[object_path.relative_to(root).as_posix()],
                    )
                except DocumentQuotaError as exc:
                    raise DocumentImportError(
                        exc.code, "Document storage quota is unavailable or exhausted"
                    ) from exc
                storage_created = _copy_immutable(
                    safe_upload, object_path,
                    root=root,
                    expected_sha256=source_sha256,
                    expected_size=source_size,
                    temporary_path=temporary_object,
                )

            extraction_id = str(uuid.uuid4())
            try:
                current_policy = read_project_access_policy(policy_path)
                with conn.transaction():
                    if not has_project_access(
                        conn, principal=principal, project=project,
                        minimum_role="manager", policy=current_policy,
                    ):
                        raise DocumentImportError("PROJECT_NOT_ALLOWED", "Project was not found")
                    project_row = conn.execute(
                        "SELECT id FROM projects WHERE slug=%s", (project,),
                    ).fetchone()
                    if project_row is None or str(project_row[0]) != project_uuid:
                        raise DocumentImportError("PROJECT_NOT_ALLOWED", "Project was not found")
                    if source_uuid is None:
                        raise DocumentImportError("SOURCE_CONFLICT", "Document source could not be resolved")
                    conn.execute(
                        "INSERT INTO sources(id,project_id,kind,external_id,title,meta) "
                        "VALUES (%s::uuid,%s::uuid,'document',%s,%s,%s::jsonb) "
                        "ON CONFLICT (project_id,kind,external_id) DO NOTHING",
                        (source_uuid, project_uuid, external_id, title.strip(),
                         json.dumps({"kiber_document": True})),
                    )
                    source_row = conn.execute(
                        "SELECT id FROM sources WHERE project_id=%s::uuid AND kind='document' "
                        "AND external_id=%s",
                        (project_uuid, external_id),
                    ).fetchone()
                    if source_row is None or str(source_row[0]) != source_uuid:
                        raise DocumentImportError("SOURCE_CONFLICT", "Document source identity changed")
                    if document_uuid is None:
                        document_uuid = str(uuid.uuid4())
                        conn.execute(
                            "INSERT INTO documents(id,source_id,doc_type,meta,external_ref) "
                            "VALUES (%s::uuid,%s::uuid,'report',%s::jsonb,%s)",
                            (document_uuid, source_uuid,
                             json.dumps({"kiber_document": True, "title": title.strip()}), source_id),
                        )
                    else:
                        marker = conn.execute(
                            "SELECT 1 FROM documents WHERE id=%s::uuid AND source_id=%s::uuid "
                            "AND doc_type='report' AND meta->>'kiber_document'='true'",
                            (document_uuid, source_uuid),
                        ).fetchone()
                        if marker is None:
                            raise DocumentImportError("SOURCE_CONFLICT", "Source is not a managed document")
                    if existing_version is None:
                        conn.execute(
                            "INSERT INTO document_versions(id,document_id,version_number,original_sha256,"
                            "original_size_bytes,media_type,storage_key,created_by) "
                            "VALUES (%s::uuid,%s::uuid,%s,%s,%s,%s,%s,%s)",
                            (version_uuid, document_uuid, version_number, source_sha256, source_size,
                             extraction["media_type"], storage_key, principal),
                        )
                        conn.execute(
                            "INSERT INTO document_status_events(version_id,status,changed_by) "
                            "VALUES (%s::uuid,'undetermined',%s)",
                            (version_uuid, principal),
                        )
                        conn.execute(
                            "INSERT INTO document_heads(document_id,version_id) VALUES (%s::uuid,%s::uuid) "
                            "ON CONFLICT (document_id) DO UPDATE SET version_id=EXCLUDED.version_id, "
                            "updated_at=now()",
                            (document_uuid, version_uuid),
                        )
                    conn.execute(
                        "INSERT INTO document_extractions(id,version_id,parser_name,parser_version,"
                        "extraction_number,parameters_sha256,text_sha256,status,segment_count,incomplete) "
                        "VALUES (%s::uuid,%s::uuid,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)",
                        (extraction_id, version_uuid, extraction["parser_name"],
                         extraction["parser_version"], extraction_number, params_sha,
                         extraction["text_sha256"], extraction["status"], extraction["segment_count"],
                         json.dumps(extraction["incomplete"], ensure_ascii=False)),
                    )
                    inserted_segments = _insert_segments(
                        conn.cursor(), extraction_id, extraction_path,
                        expected_text_sha256=extraction["text_sha256"],
                    )
                    if inserted_segments != extraction["segment_count"]:
                        raise DocumentImportError("EXTRACTION_ARTIFACT_INVALID", "Extracted segment count changed")
                    conn.execute(
                        "INSERT INTO document_extraction_heads(version_id,extraction_id) "
                        "VALUES (%s::uuid,%s::uuid) ON CONFLICT (version_id) DO UPDATE "
                        "SET extraction_id=EXCLUDED.extraction_id,updated_at=now()",
                        (version_uuid, extraction_id),
                    )
                    if dry_run:
                        raise _DryRunRollback
            except _DryRunRollback:
                rollback_confirmed = False
                with conn.transaction():
                    counts_after = _project_counts(conn, project, external_id)
                rollback_confirmed = counts_before == counts_after
                if not rollback_confirmed:
                    raise DocumentImportError(
                        "DRY_RUN_ROLLBACK_UNCONFIRMED", "Dry-run rollback could not be confirmed"
                    )
                if storage_created and object_path is not None:
                    _unlink_created_object(object_path)
                return {
                    "status": "dry_run",
                    "project": project,
                    "source_id": source_id,
                    "document_id": document_uuid,
                    "version_id": version_uuid,
                    "version": version_number,
                    "extraction_id": extraction_id,
                    "extraction_version": extraction_number,
                    "extraction_status": extraction["status"],
                    "segments": inserted_segments,
                    "incomplete": extraction["incomplete"],
                    "incomplete_count": len(extraction["incomplete"]),
                    "dry_run": True,
                    "original_sha256": source_sha256,
                    "original_size_bytes": source_size,
                    "rollback_confirmed": rollback_confirmed,
                }
            return {
                "status": extraction["status"],
                "project": project,
                "source_id": source_id,
                "document_id": document_uuid,
                "version_id": version_uuid,
                "version": version_number,
                "extraction_id": extraction_id,
                "extraction_version": extraction_number,
                "extraction_status": extraction["status"],
                "segments": inserted_segments,
                "empty_segments": extraction["empty_segments"],
                "incomplete": extraction["incomplete"],
                "incomplete_count": extraction["incomplete_count"],
                "original_sha256": source_sha256,
                "original_size_bytes": source_size,
                "storage_key": storage_key,
                "dry_run": False,
            }
        except DocumentImportError:
            if storage_created and object_path is not None:
                _unlink_created_object(object_path)
            raise
        except Exception as exc:
            if storage_created and object_path is not None:
                _unlink_created_object(object_path)
            raise DocumentImportError(
                "DOCUMENT_IMPORT_FAILED", f"Document import failed ({type(exc).__name__})"
            ) from exc
        finally:
            if lock_acquired:
                try:
                    conn.execute(
                        "SELECT pg_advisory_unlock(hashtextextended(%s, 0))",
                        (f"kiber-document-import:{lock_key}",),
                    )
                    conn.commit()
                except Exception:
                    conn.rollback()
            conn.close()
    except DocumentExtractionError as exc:
        raise DocumentImportError(exc.code, str(exc)) from exc
    finally:
        try:
            extraction_path.unlink()
        except FileNotFoundError:
            pass
        try:
            info = work_dir.lstat()
            if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
                    or stat.S_IMODE(info.st_mode) != 0o700):
                raise DocumentImportError(
                    "STORAGE_CLEANUP_FAILED", "Temporary document workspace is unsafe"
                )
            import shutil

            shutil.rmtree(work_dir)
        except FileNotFoundError:
            pass
        except OSError as exc:
            raise DocumentImportError(
                "STORAGE_CLEANUP_FAILED", "Temporary document workspace cleanup failed"
            ) from exc
        if quota_reservation_id is not None:
            try:
                release_quota(root, quota_reservation_id)
            except DocumentQuotaError as exc:
                raise DocumentImportError(
                    exc.code, "Document storage reservation could not be released"
                ) from exc
        if workspace_reservation_id is not None:
            try:
                release_quota(root, workspace_reservation_id)
            except DocumentQuotaError as exc:
                raise DocumentImportError(
                    exc.code, "Document workspace reservation could not be released"
                ) from exc
