"""Bounded, UID-authenticated streaming upload transport for documents."""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
import socket
import socketserver
import stat
import struct
import threading
import time
import uuid
from pathlib import Path, PurePosixPath
from typing import Any, BinaryIO

from kiber_analyst.config_paths import runtime_path
from kiber_analyst.document_quota import (
    DocumentQuotaError,
    publish_policy,
)
from kiber_analyst.document_quota import (
    release as release_quota,
)
from kiber_analyst.document_quota import (
    reserve as reserve_quota,
)

MAX_DOCUMENT_BYTES = 4_000_000_000
MAX_HEADER_BYTES = 16 * 1024
CHUNK_BYTES = 1024 * 1024
IDLE_TIMEOUT_SECONDS = 120
MAX_SESSION_SECONDS = 6 * 60 * 60
PROJECT_RE = re.compile(r"[a-z0-9][a-z0-9-]{0,62}\Z")
SOURCE_RE = re.compile(r"document:[a-z0-9][a-z0-9._-]{0,62}\Z")
TITLE_RE = re.compile(r"[^\x00-\x1f\x7f]{1,180}\Z")
SHA256_RE = re.compile(r"[0-9a-f]{64}\Z")
EXTENSIONS = {"txt", "md", "markdown", "pdf", "docx"}


class DocumentTransferError(ValueError):
    """Safe upload transport failure."""

    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def _fail(code: str) -> None:
    raise DocumentTransferError(code)


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            _fail("DOCUMENT_STORAGE_WRITE_FAILED")
        view = view[written:]


def _read_exact(sock: socket.socket, size: int, *, deadline: float) -> bytes:
    chunks = bytearray()
    while len(chunks) < size:
        if time.monotonic() >= deadline:
            _fail("DOCUMENT_UPLOAD_TIMEOUT")
        try:
            part = sock.recv(min(CHUNK_BYTES, size - len(chunks)))
        except (OSError, TimeoutError):
            _fail("DOCUMENT_UPLOAD_INTERRUPTED")
        if not part:
            _fail("DOCUMENT_UPLOAD_INTERRUPTED")
        chunks.extend(part)
    return bytes(chunks)


def _read_fd_bounded(fd: int, limit: int) -> bytes:
    chunks = bytearray()
    while len(chunks) <= limit:
        part = os.read(fd, min(CHUNK_BYTES, limit + 1 - len(chunks)))
        if not part:
            break
        chunks.extend(part)
    return bytes(chunks)


def _send_json(sock: socket.socket, payload: dict[str, Any]) -> None:
    encoded = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode() + b"\n"
    if len(encoded) > MAX_HEADER_BYTES:
        encoded = b'{"error_code":"DOCUMENT_TRANSFER_RESPONSE_INVALID","ok":false}\n'
    sock.sendall(encoded)


def _read_json_line(sock: socket.socket) -> dict[str, Any]:
    data = bytearray()
    while len(data) <= MAX_HEADER_BYTES:
        char = sock.recv(1)
        if not char:
            _fail("DOCUMENT_TRANSFER_PROTOCOL_ERROR")
        if char == b"\n":
            try:
                value = json.loads(data)
            except (ValueError, UnicodeError):
                _fail("DOCUMENT_TRANSFER_PROTOCOL_ERROR")
            if not isinstance(value, dict):
                _fail("DOCUMENT_TRANSFER_PROTOCOL_ERROR")
            return value
        data.extend(char)
    _fail("DOCUMENT_TRANSFER_PROTOCOL_ERROR")


def _upload_root(data_root: Path) -> Path:
    _verify_directory_chain(data_root, create=True, final_owner=os.geteuid())
    root = data_root / "document-uploads"
    try:
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
        info = root.lstat()
    except OSError:
        _fail("DOCUMENT_STORAGE_UNAVAILABLE")
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
            or info.st_nlink < 2 or stat.S_IMODE(info.st_mode) != 0o700):
        _fail("DOCUMENT_STORAGE_UNSAFE")
    return root


def _verify_directory_chain(
    path: Path, *, create: bool = False, final_owner: int | None = None,
    allow_final_search: bool = False,
) -> None:
    """Reject symlinked or untrusted path components before using storage."""
    absolute = Path(os.path.abspath(path))
    current = Path("/")
    try:
        for index, component in enumerate(absolute.parts[1:], start=1):
            current /= component
            try:
                info = current.lstat()
            except FileNotFoundError:
                if not create:
                    _fail("DOCUMENT_STORAGE_UNAVAILABLE")
                current.mkdir(mode=0o700)
                info = current.lstat()
            is_final = index == len(absolute.parts) - 1
            if not stat.S_ISDIR(info.st_mode):
                _fail("DOCUMENT_STORAGE_UNSAFE")
            if is_final and final_owner is not None and info.st_uid != final_owner:
                _fail("DOCUMENT_STORAGE_UNSAFE")
            final_mode = stat.S_IMODE(info.st_mode)
            if (is_final and final_mode & 0o077
                    and not (allow_final_search and final_mode == 0o711)):
                _fail("DOCUMENT_STORAGE_UNSAFE")
            if stat.S_IMODE(info.st_mode) & 0o022:
                if not (info.st_uid == 0 and bool(info.st_mode & stat.S_ISVTX)):
                    _fail("DOCUMENT_STORAGE_UNSAFE")
            if not is_final and info.st_uid not in {0, os.geteuid()}:
                _fail("DOCUMENT_STORAGE_UNSAFE")
    except DocumentTransferError:
        raise
    except OSError:
        _fail("DOCUMENT_STORAGE_UNAVAILABLE")


def _verify_socket_directory(path: Path) -> None:
    """Require the service-owned, non-writable directory created by systemd."""
    try:
        info = path.lstat()
    except OSError:
        _fail("DOCUMENT_TRANSFER_SOCKET_DIRECTORY_UNSAFE")
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) != 0o711):
        _fail("DOCUMENT_TRANSFER_SOCKET_DIRECTORY_UNSAFE")


def _verify_config_directory(path: Path) -> None:
    """Require a root-owned config directory readable only by the service GID."""
    absolute = Path(os.path.abspath(path))
    current = Path("/")
    try:
        for index, component in enumerate(absolute.parts[1:], start=1):
            current /= component
            info = current.lstat()
            is_final = index == len(absolute.parts) - 1
            mode = stat.S_IMODE(info.st_mode)
            if not stat.S_ISDIR(info.st_mode) or info.st_uid != 0 or mode & 0o022:
                _fail("DOCUMENT_STORAGE_UNSAFE")
            if is_final and (info.st_gid != os.getegid() or mode != 0o750):
                _fail("DOCUMENT_STORAGE_UNSAFE")
    except DocumentTransferError:
        raise
    except OSError:
        _fail("DOCUMENT_STORAGE_UNAVAILABLE")


def _load_manifest(upload_id: str, data_root: Path) -> dict[str, Any]:
    try:
        canonical = str(uuid.UUID(upload_id))
    except (ValueError, TypeError, AttributeError):
        _fail("INVALID_UPLOAD_ID")
    if canonical != upload_id:
        _fail("INVALID_UPLOAD_ID")
    root = _upload_root(data_root)
    manifest_path = root / f"{upload_id}.json"
    try:
        before = manifest_path.lstat()
        if (not stat.S_ISREG(before.st_mode) or before.st_uid != os.geteuid()
                or before.st_nlink != 1 or stat.S_IMODE(before.st_mode) != 0o600
                or before.st_size > 16 * 1024):
            _fail("DOCUMENT_UPLOAD_MANIFEST_INVALID")
        fd = os.open(manifest_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
        try:
            after = os.fstat(fd)
            if ((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns,
                 before.st_ctime_ns, before.st_nlink)
                    != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns,
                        after.st_ctime_ns, after.st_nlink)
                    or not stat.S_ISREG(after.st_mode) or after.st_uid != os.geteuid()
                    or stat.S_IMODE(after.st_mode) != 0o600):
                _fail("DOCUMENT_UPLOAD_MANIFEST_INVALID")
            raw = _read_fd_bounded(fd, 16 * 1024)
            if len(raw) > 16 * 1024:
                _fail("DOCUMENT_UPLOAD_MANIFEST_INVALID")
            payload = json.loads(raw)
        finally:
            os.close(fd)
    except DocumentTransferError:
        raise
    except (OSError, ValueError, UnicodeError):
        _fail("DOCUMENT_UPLOAD_NOT_FOUND")
    expected = {
        "version", "upload_id", "project", "source_id", "title", "extension",
        "size_bytes", "sha256", "created_at",
    }
    if (not isinstance(payload, dict) or set(payload) != expected
            or payload.get("version") != 1 or payload.get("upload_id") != upload_id
            or not isinstance(payload.get("project"), str)
            or PROJECT_RE.fullmatch(payload["project"]) is None
            or not isinstance(payload.get("source_id"), str)
            or SOURCE_RE.fullmatch(payload["source_id"]) is None
            or not isinstance(payload.get("title"), str)
            or TITLE_RE.fullmatch(payload["title"]) is None
            or payload.get("extension") not in EXTENSIONS
            or type(payload.get("size_bytes")) is not int
            or not 0 <= payload["size_bytes"] <= MAX_DOCUMENT_BYTES
            or not isinstance(payload.get("sha256"), str)
            or SHA256_RE.fullmatch(payload["sha256"]) is None):
        _fail("DOCUMENT_UPLOAD_MANIFEST_INVALID")
    return payload


def inspect_upload(upload_id: str, *, data_root: Path) -> dict[str, Any]:
    """Return trusted upload metadata after rechecking the staged bytes."""
    manifest = _load_manifest(upload_id, data_root)
    root = _upload_root(data_root)
    path = root / f"{upload_id}.{manifest['extension']}"
    try:
        info = path.lstat()
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600):
            _fail("DOCUMENT_UPLOAD_FILE_UNSAFE")
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    except DocumentTransferError:
        raise
    except OSError:
        _fail("DOCUMENT_UPLOAD_FILE_MISSING")
    digest = hashlib.sha256()
    total = 0
    try:
        before = os.fstat(fd)
        if ((info.st_dev, info.st_ino) != (before.st_dev, before.st_ino)
                or not stat.S_ISREG(before.st_mode) or before.st_uid != os.geteuid()
                or before.st_nlink != 1 or stat.S_IMODE(before.st_mode) != 0o600):
            _fail("DOCUMENT_UPLOAD_FILE_UNSAFE")
        while True:
            chunk = os.read(fd, CHUNK_BYTES)
            if not chunk:
                break
            total += len(chunk)
            if total > MAX_DOCUMENT_BYTES:
                _fail("DOCUMENT_UPLOAD_TOO_LARGE")
            digest.update(chunk)
        after = os.fstat(fd)
    finally:
        os.close(fd)
    if ((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns)
            != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns)
            or total != manifest["size_bytes"] or digest.hexdigest() != manifest["sha256"]):
        _fail("DOCUMENT_UPLOAD_HASH_MISMATCH")
    return {**manifest, "staged": True}


def upload_path(upload: dict[str, Any], *, data_root: Path) -> Path:
    """Return the generated staging path only after the manifest was verified."""
    return _upload_root(data_root) / f"{upload['upload_id']}.{upload['extension']}"


def cleanup_upload(upload_id: str, *, data_root: Path) -> None:
    """Remove only a complete, hash-verified staged upload and sync its directory."""
    upload = inspect_upload(upload_id, data_root=data_root)
    root = _upload_root(data_root)
    (root / f"{upload_id}.{upload['extension']}").unlink()
    (root / f"{upload_id}.json").unlink()
    directory_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(directory_fd)
    finally:
        os.close(directory_fd)


def _validate_header(header: Any) -> dict[str, Any]:
    expected = {"version", "project", "source_id", "title", "extension", "size_bytes", "sha256"}
    if not isinstance(header, dict) or set(header) != expected or header.get("version") != 1:
        _fail("DOCUMENT_TRANSFER_PROTOCOL_ERROR")
    if not isinstance(header.get("project"), str) or PROJECT_RE.fullmatch(header["project"]) is None:
        _fail("INVALID_PROJECT")
    if not isinstance(header.get("source_id"), str) or SOURCE_RE.fullmatch(header["source_id"]) is None:
        _fail("INVALID_SOURCE_ID")
    if not isinstance(header.get("title"), str) or TITLE_RE.fullmatch(header["title"]) is None:
        _fail("INVALID_TITLE")
    if header.get("extension") not in EXTENSIONS:
        _fail("UNSUPPORTED_DOCUMENT_FORMAT")
    if (type(header.get("size_bytes")) is not int
            or not 0 <= header["size_bytes"] <= MAX_DOCUMENT_BYTES):
        _fail("DOCUMENT_UPLOAD_TOO_LARGE")
    if not isinstance(header.get("sha256"), str) or SHA256_RE.fullmatch(header["sha256"]) is None:
        _fail("INVALID_SHA256")
    return header


def client_upload(
    *, project: str, source_id: str, title: str, extension: str,
    size_bytes: int, sha256: str, stream: BinaryIO,
    socket_path: str | None = None,
) -> dict[str, Any]:
    """Stream stdin to the fixed local transfer socket and return an upload ID."""
    header = _validate_header({
        "version": 1, "project": project, "source_id": source_id, "title": title,
        "extension": extension, "size_bytes": size_bytes, "sha256": sha256,
    })
    path = socket_path or str(runtime_path("document-transfer.sock"))
    if not path.startswith("/") or ".." in PurePosixPath(path).parts:
        _fail("DOCUMENT_TRANSFER_CONFIG_INVALID")
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM | socket.SOCK_CLOEXEC)
    sock.settimeout(IDLE_TIMEOUT_SECONDS)
    digest = hashlib.sha256()
    total = 0
    try:
        sock.connect(path)
        encoded = json.dumps(header, separators=(",", ":"), sort_keys=True).encode()
        sock.sendall(struct.pack("!I", len(encoded)) + encoded)
        response = _read_json_line(sock)
        if response.get("ok") is not True:
            _fail(str(response.get("error_code", "DOCUMENT_TRANSFER_FAILED")))
        if response.get("status") != "ready":
            _fail("DOCUMENT_TRANSFER_RESPONSE_INVALID")
        deadline = time.monotonic() + MAX_SESSION_SECONDS
        while total < size_bytes:
            if time.monotonic() >= deadline:
                _fail("DOCUMENT_UPLOAD_TIMEOUT")
            chunk = stream.read(min(CHUNK_BYTES, size_bytes - total))
            if not chunk:
                _fail("DOCUMENT_UPLOAD_INTERRUPTED")
            total += len(chunk)
            if total > size_bytes:
                _fail("DOCUMENT_UPLOAD_SIZE_MISMATCH")
            digest.update(chunk)
            sock.sendall(chunk)
        if digest.hexdigest() != sha256:
            _fail("DOCUMENT_UPLOAD_HASH_MISMATCH")
        sock.shutdown(socket.SHUT_WR)
        result = _read_json_line(sock)
        if result.get("ok") is not True or result.get("status") not in {"staged", "reused"}:
            _fail(str(result.get("error_code", "DOCUMENT_TRANSFER_FAILED")))
        return {**result, "reused": result.get("status") == "reused"}
    except DocumentTransferError:
        raise
    except (OSError, TimeoutError):
        _fail("DOCUMENT_TRANSFER_UNAVAILABLE")
    finally:
        sock.close()


class _Server(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True
    allow_reuse_address = False
    request_queue_size = 32

    def __init__(self, socket_path: str, config: dict[str, Any], authorize):
        self.config = config
        self.authorize = authorize
        self._publish_lock = threading.Lock()
        root = Path(config["data_root"])
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
        publish_policy(
            root,
            storage_limit_bytes=config["storage_limit_bytes"],
            min_free_bytes=config["min_free_bytes"],
        )
        super().__init__(socket_path, _Handler)


class _Handler(socketserver.StreamRequestHandler):
    server: _Server

    def handle(self) -> None:
        connection = self.request
        connection.settimeout(IDLE_TIMEOUT_SECONDS)
        partial: Path | None = None
        published: Path | None = None
        manifest: Path | None = None
        temporary_manifest: Path | None = None
        published_manifest: Path | None = None
        descriptor = -1
        reservation_id: str | None = None
        try:
            credentials = connection.getsockopt(
                socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"),
            )
            _pid, uid, _gid = struct.unpack("3i", credentials)
            if uid not in self.server.config["allowed_uids"]:
                _fail("DOCUMENT_UPLOAD_PEER_NOT_ALLOWED")
            raw_length = _read_exact(connection, 4, deadline=time.monotonic() + IDLE_TIMEOUT_SECONDS)
            header_length = struct.unpack("!I", raw_length)[0]
            if not 1 <= header_length <= MAX_HEADER_BYTES:
                _fail("DOCUMENT_TRANSFER_PROTOCOL_ERROR")
            raw_header = _read_exact(
                connection, header_length, deadline=time.monotonic() + IDLE_TIMEOUT_SECONDS,
            )
            try:
                header = _validate_header(json.loads(raw_header))
            except (ValueError, UnicodeError):
                _fail("DOCUMENT_TRANSFER_PROTOCOL_ERROR")
            if not self.server.authorize(header["project"], header["source_id"]):
                _fail("PROJECT_NOT_ALLOWED")
            root = _upload_root(Path(self.server.config["data_root"]))
            reused = _find_reusable(self.server.config, header)
            upload_id = reused or str(uuid.uuid4())
            blob = root / f"{upload_id}.{header['extension']}"
            manifest = root / f"{upload_id}.json"
            if reused is None:
                partial = root / f".{upload_id}.partial"
                reservation_id = _reserve(self.server, header["size_bytes"], upload_id, header["extension"])
                descriptor = os.open(
                    partial, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
                    0o600,
                )
            _send_json(connection, {"ok": True, "status": "ready"})
            digest = hashlib.sha256()
            total = 0
            deadline = time.monotonic() + MAX_SESSION_SECONDS
            try:
                while total < header["size_bytes"]:
                    try:
                        chunk = connection.recv(min(CHUNK_BYTES, header["size_bytes"] - total))
                    except TimeoutError:
                        _fail("DOCUMENT_UPLOAD_TIMEOUT")
                    except OSError:
                        _fail("DOCUMENT_UPLOAD_INTERRUPTED")
                    if not chunk:
                        _fail("DOCUMENT_UPLOAD_INTERRUPTED")
                    total += len(chunk)
                    if total > header["size_bytes"]:
                        _fail("DOCUMENT_UPLOAD_SIZE_MISMATCH")
                    digest.update(chunk)
                    if descriptor >= 0:
                        _write_all(descriptor, chunk)
                    if time.monotonic() >= deadline:
                        _fail("DOCUMENT_UPLOAD_TIMEOUT")
                connection.settimeout(2)
                if connection.recv(1):
                    _fail("DOCUMENT_UPLOAD_SIZE_MISMATCH")
                if digest.hexdigest() != header["sha256"]:
                    _fail("DOCUMENT_UPLOAD_HASH_MISMATCH")
                if descriptor >= 0:
                    os.fsync(descriptor)
            finally:
                if descriptor >= 0:
                    os.close(descriptor)
                    descriptor = -1
            if reused is not None:
                inspect_upload(reused, data_root=Path(self.server.config["data_root"]))
                _send_json(connection, {
                    "ok": True, "status": "reused", "upload_id": reused,
                    "size_bytes": total, "sha256": digest.hexdigest(),
                })
                return
            payload = {
                "version": 1, "upload_id": upload_id,
                "project": header["project"], "source_id": header["source_id"],
                "title": header["title"], "extension": header["extension"],
                "size_bytes": total, "sha256": digest.hexdigest(),
                "created_at": int(time.time()),
            }
            with self.server._publish_lock:
                concurrent_reuse = _find_reusable(self.server.config, header)
                if concurrent_reuse is not None:
                    if partial is not None:
                        partial.unlink()
                        partial = None
                    _send_json(connection, {
                        "ok": True, "status": "reused", "upload_id": concurrent_reuse,
                        "size_bytes": total, "sha256": digest.hexdigest(),
                    })
                    return
                os.rename(partial, blob)
                partial = None
                published = blob
                temporary_manifest = root / f".{upload_id}.manifest.partial"
                fd = os.open(
                    temporary_manifest,
                    os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
                    0o600,
                )
                try:
                    data = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode() + b"\n"
                    _write_all(fd, data)
                    os.fsync(fd)
                finally:
                    os.close(fd)
                os.rename(temporary_manifest, manifest)
                temporary_manifest = None
                published_manifest = manifest
                directory_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
                published = None
                published_manifest = None
            if reservation_id is not None:
                _release(self.server, reservation_id)
                reservation_id = None
            _send_json(connection, {"ok": True, "status": "staged", "upload_id": upload_id,
                                    "size_bytes": total, "sha256": digest.hexdigest()})
        except DocumentTransferError as exc:
            with contextlib.suppress(OSError):
                _send_json(connection, {"ok": False, "error_code": exc.code})
        except Exception:
            with contextlib.suppress(OSError):
                _send_json(connection, {"ok": False, "error_code": "DOCUMENT_TRANSFER_FAILED"})
        finally:
            if descriptor >= 0:
                try:
                    os.close(descriptor)
                except OSError:
                    pass
            if partial is not None:
                try:
                    partial.unlink()
                except OSError:
                    pass
            if published is not None:
                try:
                    published.unlink()
                except OSError:
                    pass
            if temporary_manifest is not None:
                try:
                    temporary_manifest.unlink()
                except OSError:
                    pass
            if published_manifest is not None:
                try:
                    published_manifest.unlink()
                except OSError:
                    pass
            if reservation_id is not None:
                try:
                    _release(self.server, reservation_id)
                except DocumentTransferError:
                    pass


def _tree_size(path: Path) -> int:
    total = 0
    for entry in path.iterdir():
        info = entry.lstat()
        if stat.S_ISDIR(info.st_mode):
            total += _tree_size(entry)
        elif (stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid()
              and info.st_nlink == 1):
            total += info.st_size
        else:
            _fail("DOCUMENT_STORAGE_UNSAFE")
    return total


def _reserve(server: _Server, size: int, upload_id: str, extension: str) -> str:
    root = Path(server.config["data_root"])
    uploads = _upload_root(root)
    reserved_paths = [
        (uploads / f".{upload_id}.partial").relative_to(root).as_posix(),
        (uploads / f"{upload_id}.{extension}").relative_to(root).as_posix(),
    ]
    try:
        # Reserve bounded room for the upload blob plus its private manifest.
        return reserve_quota(
            root,
            size + 4096,
            storage_limit_bytes=server.config["storage_limit_bytes"],
            min_free_bytes=server.config["min_free_bytes"],
            excluded_paths=reserved_paths,
        )
    except DocumentQuotaError as exc:
        _fail(exc.code)


def _release(server: _Server, reservation_id: str) -> None:
    try:
        release_quota(Path(server.config["data_root"]), reservation_id)
    except DocumentQuotaError as exc:
        _fail(exc.code)


def _find_reusable(config: dict[str, Any], header: dict[str, Any]) -> str | None:
    root = _upload_root(Path(config["data_root"]))
    checked = 0
    for path in root.glob("*.json"):
        checked += 1
        if checked > 10_000:
            _fail("DOCUMENT_UPLOAD_INDEX_LIMIT")
        upload_id = path.stem
        try:
            manifest = _load_manifest(upload_id, root.parent)
        except DocumentTransferError:
            continue
        if all(manifest.get(key) == header.get(key) for key in (
            "project", "source_id", "title", "extension", "size_bytes", "sha256",
        )):
            inspect_upload(upload_id, data_root=root.parent)
            return upload_id
    return None


def load_config(path: str) -> dict[str, Any]:
    candidate = Path(path)
    try:
        if not candidate.is_absolute():
            _fail("DOCUMENT_TRANSFER_CONFIG_INVALID")
        _verify_config_directory(candidate.parent)
        info = candidate.lstat()
        if (not stat.S_ISREG(info.st_mode)
                or info.st_uid != 0 or info.st_nlink != 1
                or info.st_gid != os.getegid()
                or stat.S_IMODE(info.st_mode) not in {0o440, 0o640}
                or info.st_size > 32 * 1024):
            _fail("DOCUMENT_TRANSFER_CONFIG_INVALID")
        fd = os.open(candidate, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
        try:
            opened = os.fstat(fd)
            if ((info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns,
                 info.st_ctime_ns, info.st_nlink)
                    != (opened.st_dev, opened.st_ino, opened.st_size, opened.st_mtime_ns,
                        opened.st_ctime_ns, opened.st_nlink)
                    or not stat.S_ISREG(opened.st_mode) or opened.st_uid != 0
                    or opened.st_gid != os.getegid()
                    or stat.S_IMODE(opened.st_mode) not in {0o440, 0o640}):
                _fail("DOCUMENT_TRANSFER_CONFIG_INVALID")
            raw = _read_fd_bounded(fd, 32 * 1024)
        finally:
            os.close(fd)
        if len(raw) > 32 * 1024:
            _fail("DOCUMENT_TRANSFER_CONFIG_INVALID")
        config = json.loads(raw)
    except DocumentTransferError:
        raise
    except (OSError, ValueError, UnicodeError):
        _fail("DOCUMENT_TRANSFER_CONFIG_INVALID")
    expected = {
        "version", "socket_path", "data_root", "broker_socket", "allowed_uids",
        "socket_gid", "storage_limit_bytes", "min_free_bytes",
    }
    if not isinstance(config, dict) or set(config) != expected or config.get("version") != 1:
        _fail("DOCUMENT_TRANSFER_CONFIG_INVALID")
    for key in ("socket_path", "data_root", "broker_socket"):
        value = config.get(key)
        if (not isinstance(value, str) or not value.startswith("/")
                or ".." in PurePosixPath(value).parts or "\x00" in value):
            _fail("DOCUMENT_TRANSFER_CONFIG_INVALID")
    allowed = config.get("allowed_uids")
    if (not isinstance(allowed, list) or not allowed
            or any(type(uid) is not int or uid <= 0 or uid == os.geteuid() for uid in allowed)
            or len(set(allowed)) != len(allowed)
            or type(config.get("socket_gid")) is not int or config["socket_gid"] < 0
            or type(config.get("storage_limit_bytes")) is not int
            or not MAX_DOCUMENT_BYTES <= config["storage_limit_bytes"] <= 1024**4
            or type(config.get("min_free_bytes")) is not int
            or config["min_free_bytes"] < 0
            or config["min_free_bytes"] >= config["storage_limit_bytes"]):
        _fail("DOCUMENT_TRANSFER_CONFIG_INVALID")
    return config


def _authorize_via_broker(config: dict[str, Any], project: str, source_id: str) -> bool:
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM | socket.SOCK_CLOEXEC)
    sock.settimeout(30)
    try:
        sock.connect(config["broker_socket"])
        sock.sendall(json.dumps(
            ["document-upload-authorize", project, source_id], separators=(",", ":"),
        ).encode() + b"\n")
        with sock.makefile("rb") as stream:
            raw = stream.readline(16 * 1024 + 1)
        if len(raw) > 16 * 1024 or not raw.endswith(b"\n"):
            _fail("BROKER_RESPONSE_INVALID")
        result = json.loads(raw)
    except DocumentTransferError:
        raise
    except Exception:
        _fail("BROKER_UNAVAILABLE")
    finally:
        sock.close()
    if not isinstance(result, dict) or result.get("ok") is not True:
        code = result.get("error_code") if isinstance(result, dict) else None
        _fail(code if isinstance(code, str) and re.fullmatch(r"[A-Z0-9_]{2,80}", code)
              else "PROJECT_NOT_ALLOWED")
    return result.get("authorized") is True


def serve(config: dict[str, Any], *, authorize=None) -> None:
    """Run a local stream service. Authorization is delegated to the broker."""
    if authorize is None:
        def authorize(project, source_id):
            return _authorize_via_broker(config, project, source_id)
    socket_path = config["socket_path"]
    parent = Path(socket_path).parent
    _verify_directory_chain(parent, final_owner=os.geteuid(), allow_final_search=True)
    _verify_socket_directory(parent)
    if Path(socket_path).exists() or Path(socket_path).is_symlink():
        _fail("DOCUMENT_TRANSFER_SOCKET_EXISTS")
    _upload_root(Path(config["data_root"]))
    server = _Server(socket_path, config, authorize)
    try:
        os.chmod(socket_path, 0o660)
        os.chown(socket_path, -1, config["socket_gid"])
        server.serve_forever(poll_interval=0.5)
    finally:
        server.server_close()
        try:
            Path(socket_path).unlink()
        except FileNotFoundError:
            pass


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(prog="kiber-analyst-document-transferd")
    parser.add_argument("--config", required=True)
    args = parser.parse_args(argv)
    config = load_config(args.config)
    serve(config)
    return 0
