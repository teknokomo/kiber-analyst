"""Shared, crash-safe storage quota reservations for uploads and imports."""

from __future__ import annotations

import fcntl
import json
import os
import shutil
import stat
import uuid
from pathlib import Path, PurePosixPath
from typing import Any


class DocumentQuotaError(ValueError):
    """Safe document storage quota error."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def _fail(code: str) -> None:
    raise DocumentQuotaError(code)


def _check_root(root: Path) -> Path:
    try:
        info = root.lstat()
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) & 0o077):
            _fail("DOCUMENT_STORAGE_UNSAFE")
        return root
    except OSError:
        _fail("DOCUMENT_STORAGE_QUOTA_UNAVAILABLE")


def _lock(root: Path) -> int:
    path = root / ".document-quota.lock"
    descriptor = -1
    try:
        descriptor = os.open(
            path, os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0)
            | getattr(os, "O_CLOEXEC", 0), 0o600,
        )
        info = os.fstat(descriptor)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600):
            _fail("DOCUMENT_STORAGE_UNSAFE")
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        return descriptor
    except DocumentQuotaError:
        if descriptor >= 0:
            os.close(descriptor)
        raise
    except OSError:
        if descriptor >= 0:
            os.close(descriptor)
        _fail("DOCUMENT_STORAGE_QUOTA_UNAVAILABLE")


def _sync_directory(path: Path) -> None:
    descriptor = os.open(
        path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0),
    )
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def publish_policy(root: Path, *, storage_limit_bytes: int, min_free_bytes: int) -> None:
    """Publish the transfer service's non-secret quota policy for the worker."""
    root = _check_root(root)
    if (type(storage_limit_bytes) is not int or storage_limit_bytes < 1
            or type(min_free_bytes) is not int or min_free_bytes < 0
            or min_free_bytes >= storage_limit_bytes):
        _fail("DOCUMENT_TRANSFER_CONFIG_INVALID")
    descriptor = _lock(root)
    temporary = root / ".document-quota-policy.tmp"
    target = root / ".document-quota-policy.json"
    try:
        if target.is_symlink() or temporary.is_symlink():
            _fail("DOCUMENT_STORAGE_UNSAFE")
        raw = json.dumps({
            "version": 1,
            "storage_limit_bytes": storage_limit_bytes,
            "min_free_bytes": min_free_bytes,
        }, sort_keys=True, separators=(",", ":")).encode() + b"\n"
        fd = os.open(
            temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC
            | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0), 0o600,
        )
        with os.fdopen(fd, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, target)
        os.chmod(target, 0o600)
        _sync_directory(root)
    except DocumentQuotaError:
        raise
    except OSError:
        _fail("DOCUMENT_STORAGE_QUOTA_UNAVAILABLE")
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
        os.close(descriptor)


def load_policy(root: Path) -> dict[str, int]:
    root = _check_root(root)
    path = root / ".document-quota-policy.json"
    try:
        info = path.lstat()
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_size > 4096):
            _fail("DOCUMENT_STORAGE_UNSAFE")
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
        try:
            opened = os.fstat(fd)
            if (opened.st_dev, opened.st_ino, opened.st_size, opened.st_mtime_ns) != (
                info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns,
            ):
                _fail("DOCUMENT_STORAGE_UNSAFE")
            raw = os.read(fd, 4097)
        finally:
            os.close(fd)
        value = json.loads(raw)
        if (not isinstance(value, dict) or set(value) != {
                "version", "storage_limit_bytes", "min_free_bytes"}
                or value.get("version") != 1
                or type(value.get("storage_limit_bytes")) is not int
                or value["storage_limit_bytes"] < 1
                or type(value.get("min_free_bytes")) is not int
                or value["min_free_bytes"] < 0
                or value["min_free_bytes"] >= value["storage_limit_bytes"]):
            _fail("DOCUMENT_STORAGE_QUOTA_UNAVAILABLE")
        return {
            "storage_limit_bytes": value["storage_limit_bytes"],
            "min_free_bytes": value["min_free_bytes"],
        }
    except DocumentQuotaError:
        raise
    except (OSError, ValueError, UnicodeError):
        _fail("DOCUMENT_STORAGE_QUOTA_UNAVAILABLE")


def _process_start_ticks(pid: int) -> int | None:
    try:
        raw = Path(f"/proc/{pid}/stat").read_text(encoding="ascii")
        tail = raw[raw.rfind(")") + 2 :].split()
        return int(tail[19])
    except FileNotFoundError:
        return None
    except OSError:
        _fail("DOCUMENT_STORAGE_QUOTA_UNAVAILABLE")
    except (ValueError, IndexError):
        _fail("DOCUMENT_STORAGE_QUOTA_UNAVAILABLE")


def _safe_relative(value: Any) -> PurePosixPath:
    path = PurePosixPath(value) if isinstance(value, str) else None
    if (path is None or path.is_absolute() or not path.parts
            or any(part in {"", ".", ".."} for part in path.parts)
            or "\\" in value):
        _fail("DOCUMENT_STORAGE_UNSAFE")
    return path


def _reservation_directory(root: Path) -> Path:
    path = root / ".document-quota-reservations"
    try:
        path.mkdir(mode=0o700, exist_ok=True)
        info = path.lstat()
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) != 0o700):
            _fail("DOCUMENT_STORAGE_UNSAFE")
    except DocumentQuotaError:
        raise
    except OSError:
        _fail("DOCUMENT_STORAGE_QUOTA_UNAVAILABLE")
    return path


def _read_active(root: Path) -> list[dict[str, Any]]:
    directory = _reservation_directory(root)
    records: list[dict[str, Any]] = []
    stale: list[Path] = []
    for path in directory.iterdir():
        info = path.lstat()
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600
                or path.suffix != ".json" or len(path.stem) != 32):
            _fail("DOCUMENT_STORAGE_UNSAFE")
        try:
            value = json.loads(path.read_bytes())
        except (OSError, ValueError, UnicodeError):
            _fail("DOCUMENT_STORAGE_QUOTA_UNAVAILABLE")
        expected = {
            "version", "size_bytes", "pid", "process_start_ticks", "paths", "cleanup_paths",
        }
        if (not isinstance(value, dict) or set(value) != expected or value["version"] != 1
                or type(value["size_bytes"]) is not int or value["size_bytes"] <= 0
                or type(value["pid"]) is not int or value["pid"] <= 0
                or type(value["process_start_ticks"]) is not int
                or not isinstance(value["paths"], list)
                or not isinstance(value["cleanup_paths"], list)):
            _fail("DOCUMENT_STORAGE_QUOTA_UNAVAILABLE")
        normalized = [str(_safe_relative(item)) for item in value["paths"]]
        cleanup_paths = [str(_safe_relative(item)) for item in value["cleanup_paths"]]
        if len(set(normalized)) != len(normalized):
            _fail("DOCUMENT_STORAGE_QUOTA_UNAVAILABLE")
        value["paths"] = normalized
        value["cleanup_paths"] = cleanup_paths
        if _process_start_ticks(value["pid"]) != value["process_start_ticks"]:
            stale.append(path)
            for cleanup_path in cleanup_paths:
                relative = _safe_relative(cleanup_path)
                if (len(relative.parts) != 2 or relative.parts[0] != "document-work"
                        or len(relative.parts[1]) != 32
                        or any(char not in "0123456789abcdef" for char in relative.parts[1])):
                    _fail("DOCUMENT_STORAGE_UNSAFE")
                target = root.joinpath(*relative.parts)
                try:
                    info = target.lstat()
                except FileNotFoundError:
                    continue
                if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
                        or stat.S_IMODE(info.st_mode) != 0o700):
                    _fail("DOCUMENT_STORAGE_UNSAFE")
                shutil.rmtree(target)
        else:
            records.append(value)
    for path in stale:
        path.unlink()
    if stale:
        _sync_directory(directory)
    return records


def _tree_size(root: Path, excluded: set[str]) -> int:
    total = 0
    for name in ("document-uploads", "document-store"):
        start = root / name
        try:
            start.lstat()
        except FileNotFoundError:
            continue
        pending = [start]
        while pending:
            current = pending.pop()
            info = current.lstat()
            if stat.S_ISDIR(info.st_mode):
                if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
                    _fail("DOCUMENT_STORAGE_UNSAFE")
                pending.extend(current.iterdir())
            elif (stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid()
                  and info.st_nlink == 1 and not stat.S_IMODE(info.st_mode) & 0o077):
                relative = current.relative_to(root).as_posix()
                if relative not in excluded:
                    total += info.st_size
            else:
                _fail("DOCUMENT_STORAGE_UNSAFE")
    return total


def _allocated_excluded(root: Path, paths: list[str]) -> int:
    allocated = 0
    seen: set[tuple[int, int]] = set()
    for relative in paths:
        current = root
        for component in _safe_relative(relative).parts:
            current = current / component
            try:
                info = current.lstat()
            except FileNotFoundError:
                current = None
                break
            except OSError:
                _fail("DOCUMENT_STORAGE_UNSAFE")
            if current != root and stat.S_ISLNK(info.st_mode):
                _fail("DOCUMENT_STORAGE_UNSAFE")
        if current is None:
            continue
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid():
            _fail("DOCUMENT_STORAGE_UNSAFE")
        inode = (info.st_dev, info.st_ino)
        if inode not in seen:
            seen.add(inode)
            allocated += getattr(info, "st_blocks", 0) * 512 or info.st_size
    return allocated


def reserve(
    root: Path,
    size_bytes: int,
    *,
    storage_limit_bytes: int,
    min_free_bytes: int,
    excluded_paths: list[str],
    cleanup_paths: list[str] | None = None,
) -> str:
    """Reserve quota across transfer and worker processes before writing."""
    root = _check_root(root)
    if (type(size_bytes) is not int or size_bytes <= 0
            or type(storage_limit_bytes) is not int or storage_limit_bytes <= 0
            or type(min_free_bytes) is not int or min_free_bytes < 0
            or min_free_bytes >= storage_limit_bytes):
        _fail("DOCUMENT_TRANSFER_CONFIG_INVALID")
    normalized = [str(_safe_relative(path)) for path in excluded_paths]
    if len(set(normalized)) != len(normalized):
        _fail("DOCUMENT_STORAGE_UNSAFE")
    descriptor = _lock(root)
    try:
        active = _read_active(root)
        excluded = {path for item in active for path in item["paths"]} | set(normalized)
        used = _tree_size(root, excluded)
        reserved = sum(item["size_bytes"] for item in active)
        allocated = sum(_allocated_excluded(root, item["paths"]) for item in active)
        own_allocated = _allocated_excluded(root, normalized)
        free = shutil.disk_usage(root).free
        if (used + reserved + size_bytes > storage_limit_bytes
                or free - max(0, reserved - allocated)
                - max(0, size_bytes - own_allocated) - min_free_bytes < 0):
            _fail("DOCUMENT_STORAGE_QUOTA_EXCEEDED")
        lease_id = uuid.uuid4().hex
        directory = _reservation_directory(root)
        path = directory / f"{lease_id}.json"
        value = {
            "version": 1,
            "size_bytes": size_bytes,
            "pid": os.getpid(),
            "process_start_ticks": _process_start_ticks(os.getpid()),
            "paths": normalized,
            "cleanup_paths": [str(_safe_relative(path)) for path in (cleanup_paths or [])],
        }
        if value["process_start_ticks"] is None:
            _fail("DOCUMENT_STORAGE_QUOTA_UNAVAILABLE")
        raw = json.dumps(value, sort_keys=True, separators=(",", ":")).encode() + b"\n"
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        _sync_directory(directory)
        return lease_id
    except DocumentQuotaError:
        raise
    except OSError:
        _fail("DOCUMENT_STORAGE_QUOTA_UNAVAILABLE")
    finally:
        os.close(descriptor)


def release(root: Path, lease_id: str) -> None:
    """Release one exact reservation without touching its data files."""
    root = _check_root(root)
    if not isinstance(lease_id, str) or len(lease_id) != 32 or any(
        char not in "0123456789abcdef" for char in lease_id
    ):
        _fail("DOCUMENT_STORAGE_QUOTA_UNAVAILABLE")
    descriptor = _lock(root)
    try:
        directory = _reservation_directory(root)
        path = directory / f"{lease_id}.json"
        try:
            info = path.lstat()
        except FileNotFoundError:
            return
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600):
            _fail("DOCUMENT_STORAGE_UNSAFE")
        path.unlink()
        _sync_directory(directory)
    except DocumentQuotaError:
        raise
    except OSError:
        _fail("DOCUMENT_STORAGE_QUOTA_UNAVAILABLE")
    finally:
        os.close(descriptor)
