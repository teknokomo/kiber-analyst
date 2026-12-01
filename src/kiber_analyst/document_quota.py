"""Shared, crash-safe storage quota reservations for uploads and imports."""

from __future__ import annotations

import fcntl
import json
import os
import shutil
import stat
import time
import uuid
from contextlib import contextmanager
from pathlib import Path, PurePosixPath
from typing import Any, Iterator


class DocumentQuotaError(ValueError):
    """Safe document storage quota error."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


LOCK_WAIT_SECONDS = 10.0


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
        deadline = time.monotonic() + LOCK_WAIT_SECONDS
        while True:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    _fail("DOCUMENT_STORAGE_QUOTA_UNAVAILABLE")
                time.sleep(min(0.05, remaining))
        return descriptor
    except DocumentQuotaError:
        if descriptor >= 0:
            os.close(descriptor)
        raise
    except OSError:
        if descriptor >= 0:
            os.close(descriptor)
        _fail("DOCUMENT_STORAGE_QUOTA_UNAVAILABLE")


@contextmanager
def publication_guard(root: Path) -> Iterator[None]:
    """Serialize only the brief create-only publication window with quota scans."""
    descriptor = _lock(_check_root(root))
    try:
        yield
    finally:
        os.close(descriptor)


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
        # `comm` is parenthesized and may contain spaces or `)`; field 22
        # (`starttime`) is index 19 after the closing `)` and state field.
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


def _work_cleanup_target(root: Path, value: Any) -> tuple[str, Path]:
    """Accept cleanup authority only for one generated private work directory."""
    relative = _safe_relative(value)
    if (len(relative.parts) != 2 or relative.parts[0] != "document-work"
            or len(relative.parts[1]) != 32
            or any(char not in "0123456789abcdef" for char in relative.parts[1])):
        _fail("DOCUMENT_STORAGE_UNSAFE")
    current = root
    for index, component in enumerate(relative.parts):
        current = current / component
        try:
            info = current.lstat()
        except FileNotFoundError:
            break
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) != 0o700):
            _fail("DOCUMENT_STORAGE_UNSAFE")
        if index == 0 and current.name != "document-work":
            _fail("DOCUMENT_STORAGE_UNSAFE")
    return str(relative), root.joinpath(*relative.parts)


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
        cleanup_targets = [_work_cleanup_target(root, item) for item in value["cleanup_paths"]]
        cleanup_paths = [item[0] for item in cleanup_targets]
        if len(set(normalized)) != len(normalized):
            _fail("DOCUMENT_STORAGE_QUOTA_UNAVAILABLE")
        value["paths"] = normalized
        value["cleanup_paths"] = cleanup_paths
        if _process_start_ticks(value["pid"]) != value["process_start_ticks"]:
            stale.append(path)
            for _cleanup_path, target in cleanup_targets:
                try:
                    target.lstat()
                except FileNotFoundError:
                    continue
                shutil.rmtree(target)
                _sync_directory(target.parent)
        else:
            records.append(value)
    for path in stale:
        path.unlink()
    if stale:
        _sync_directory(directory)
    return records


def _directory_usage(path: Path) -> tuple[int, int]:
    """Measure a private work tree once, including temporary hardlinks."""
    try:
        root_info = path.lstat()
    except FileNotFoundError:
        return 0, 0
    if (not stat.S_ISDIR(root_info.st_mode) or root_info.st_uid != os.geteuid()
            or stat.S_IMODE(root_info.st_mode) != 0o700):
        _fail("DOCUMENT_STORAGE_UNSAFE")
    pending = [path]
    files: dict[tuple[int, int], tuple[int, int, int]] = {}
    occurrences: dict[tuple[int, int], int] = {}
    while pending:
        current = pending.pop()
        for child in current.iterdir():
            info = child.lstat()
            if stat.S_ISDIR(info.st_mode):
                if (info.st_uid != os.geteuid()
                        or stat.S_IMODE(info.st_mode) != 0o700):
                    _fail("DOCUMENT_STORAGE_UNSAFE")
                pending.append(child)
            elif (stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid()
                  and not stat.S_IMODE(info.st_mode) & 0o077):
                inode = (info.st_dev, info.st_ino)
                occurrences[inode] = occurrences.get(inode, 0) + 1
                allocated = getattr(info, "st_blocks", None)
                files[inode] = (
                    info.st_size,
                    info.st_size if allocated is None else allocated * 512,
                    info.st_nlink,
                )
            else:
                _fail("DOCUMENT_STORAGE_UNSAFE")
    logical = allocated = 0
    for inode, (size, blocks, links) in files.items():
        if links != occurrences[inode]:
            _fail("DOCUMENT_STORAGE_UNSAFE")
        logical += size
        allocated += blocks
    return logical, allocated


def _tree_size(root: Path, excluded: set[str], excluded_subtrees: set[str]) -> int:
    total = 0
    for name in ("document-uploads", "document-store", "document-work"):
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
                relative = current.relative_to(root).as_posix()
                if relative in excluded_subtrees:
                    continue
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
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_nlink != 1):
            _fail("DOCUMENT_STORAGE_UNSAFE")
        inode = (info.st_dev, info.st_ino)
        if inode not in seen:
            seen.add(inode)
            blocks = getattr(info, "st_blocks", None)
            allocated += info.st_size if blocks is None else blocks * 512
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
    cleanup = [_work_cleanup_target(root, path)[0] for path in (cleanup_paths or [])]
    if len(set(normalized)) != len(normalized):
        _fail("DOCUMENT_STORAGE_UNSAFE")
    if len(set(cleanup)) != len(cleanup):
        _fail("DOCUMENT_STORAGE_UNSAFE")
    descriptor = _lock(root)
    try:
        active = _read_active(root)
        active_paths: set[str] = set()
        workspaces: set[str] = set()
        for item in active:
            for path in item["paths"]:
                if path in active_paths:
                    _fail("DOCUMENT_STORAGE_UNSAFE")
                active_paths.add(path)
            for path in item["cleanup_paths"]:
                if path in workspaces:
                    _fail("DOCUMENT_STORAGE_UNSAFE")
                workspaces.add(path)
        if workspaces.intersection(cleanup):
            _fail("DOCUMENT_STORAGE_UNSAFE")
        if active_paths.intersection(normalized):
            _fail("DOCUMENT_STORAGE_UNSAFE")
        if any(
            path == workspace or path.startswith(workspace + "/")
            or workspace.startswith(path + "/")
            for path in normalized + cleanup for workspace in workspaces
        ) or any(
            path == workspace or path.startswith(workspace + "/")
            or workspace.startswith(path + "/")
            for path in active_paths for workspace in cleanup
        ):
            _fail("DOCUMENT_STORAGE_UNSAFE")

        excluded = active_paths | set(normalized)
        excluded_subtrees = workspaces
        used = _tree_size(root, excluded, excluded_subtrees)
        reserved = sum(item["size_bytes"] for item in active)
        unallocated_reservations = 0
        for item in active:
            reservation_size = item["size_bytes"]
            allocated_for_item = 0
            logical_for_item = 0
            item_workspaces = item["cleanup_paths"]
            for cleanup_path in item_workspaces:
                logical, allocated_bytes = _directory_usage(root / cleanup_path)
                logical_for_item += logical
                allocated_for_item += allocated_bytes
            if logical_for_item > reservation_size:
                _fail("DOCUMENT_STORAGE_QUOTA_EXCEEDED")
            external_paths = [
                path for path in item["paths"]
                if not any(path == subtree or path.startswith(subtree + "/")
                           for subtree in item_workspaces)
            ]
            allocated_for_item += _allocated_excluded(root, external_paths)
            # Filesystem block granularity can make one tiny file occupy more
            # blocks than its lease. Credit only this lease's own reservation;
            # excess blocks must not satisfy another operation's outstanding
            # budget.
            credited = min(reservation_size, allocated_for_item)
            unallocated_reservations += max(0, reservation_size - credited)
        own_allocated = _allocated_excluded(root, normalized)
        own_unallocated = max(0, size_bytes - min(size_bytes, own_allocated))
        free = shutil.disk_usage(root).free
        # The configured quota is logical; the free-space gate reserves the
        # still-unallocated part as a conservative byte-for-byte upper bound.
        # Filesystems that compress or deduplicate may be rejected early, but
        # the check must never assume those savings before they are realized.
        if (used + reserved + size_bytes > storage_limit_bytes
                or free - unallocated_reservations - own_unallocated - min_free_bytes < 0):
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
            "cleanup_paths": cleanup,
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
