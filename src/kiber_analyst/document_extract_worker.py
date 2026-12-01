"""Private subprocess entry point for document extraction."""

from __future__ import annotations

import hashlib
import json
import os
import resource
import signal
import sys
from pathlib import Path
from typing import Any


def _bootstrap_package_path() -> str:
    source_root = str(Path(__file__).resolve().parents[1])
    sys.path.insert(0, source_root)
    return source_root


def _write(value: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(value, separators=(",", ":"), ensure_ascii=True) + "\n")
    sys.stdout.flush()


def _probe(
    landlock_abi: int, *, namespace_ids: dict[str, str],
    signal_self: bool = False, chmod_target: str | None = None,
    landlock_target: str | None = None,
) -> int:
    import ctypes
    import errno
    import socket

    from kiber_analyst.document_sandbox import (
        MAX_WORKER_FILE_BYTES,
        MAX_WORKER_MEMORY_BYTES,
    )

    try:
        socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    except OSError as exc:
        socket_denied = exc.errno == errno.EPERM
    else:
        socket_denied = False
    denied_paths = []
    for path in ("/etc/passwd", landlock_target):
        if path is None:
            continue
        try:
            with open(path, "rb") as stream:
                stream.read(1)
        except OSError as exc:
            denied_paths.append(exc.errno in {errno.EACCES, errno.EPERM})
        else:
            denied_paths.append(False)
    filesystem_denied = len(denied_paths) == 2 and all(denied_paths)
    signal_denied: bool | None = None
    if signal_self:
        received_signal = False

        def record_signal(_signum: int, _frame: Any) -> None:
            nonlocal received_signal
            received_signal = True

        previous_handler = signal.signal(signal.SIGTERM, record_signal)
        try:
            try:
                os.kill(os.getpid(), signal.SIGTERM)
            except OSError as exc:
                signal_denied = exc.errno == errno.EPERM
            else:
                signal_denied = not received_signal
        finally:
            signal.signal(signal.SIGTERM, previous_handler)
    metadata_change_denied: bool | None = None
    if chmod_target is not None:
        try:
            os.chmod(chmod_target, 0o644)
        except OSError as exc:
            metadata_change_denied = exc.errno == errno.EPERM
        else:
            metadata_change_denied = False
    libc = ctypes.CDLL(None, use_errno=True)
    seccomp_mode = int(libc.prctl(21, 0, 0, 0, 0))
    _write({
        "ok": True,
        "report": {
            "pid": os.getpid(),
            "seccomp": seccomp_mode,
            "socket_denied": socket_denied,
            "filesystem_denied": filesystem_denied,
            "signal_denied": signal_denied,
            "metadata_change_denied": metadata_change_denied,
            "landlock_abi": landlock_abi,
            "namespace_ids": namespace_ids,
            "memory_limit_bytes": MAX_WORKER_MEMORY_BYTES,
            "cpu_limit_seconds": resource.getrlimit(resource.RLIMIT_CPU)[0],
            "file_limit_bytes": MAX_WORKER_FILE_BYTES,
            "inherited_test_secret": "KIBER_TEST_SECRET" in os.environ,
        },
    })
    return 0


def main() -> int:
    os.umask(0o077)
    if len(sys.argv) != 1:
        _write({"ok": False, "code": "SANDBOX_REQUEST_INVALID"})
        return 1
    try:
        site_dir = _bootstrap_package_path()
    except (OSError, RuntimeError):
        _write({"ok": False, "code": "SANDBOX_UNAVAILABLE"})
        return 1
    try:
        from kiber_analyst.document_sandbox import (
            apply_worker_limits,
            install_filesystem_filter,
            install_no_network_filter,
        )

        apply_worker_limits()
        install_no_network_filter()
    except Exception:
        _write({"ok": False, "code": "SANDBOX_UNAVAILABLE"})
        return 1
    try:
        namespace_ids = {
            name: os.readlink(f"/proc/self/ns/{name}") for name in ("user", "pid", "net")
        }
    except OSError:
        _write({"ok": False, "code": "SANDBOX_UNAVAILABLE"})
        return 1
    if os.getpid() != 1:
        _write({"ok": False, "code": "SANDBOX_UNAVAILABLE"})
        return 1

    try:
        raw = sys.stdin.buffer.readline(16 * 1024 + 1)
        if len(raw) > 16 * 1024 or not raw.endswith(b"\n"):
            raise ValueError
        request = json.loads(raw)
        if sys.stdin.buffer.read(1):
            raise ValueError
        if not isinstance(request, dict) or request.get("mode") not in {"extract", "probe"}:
            raise ValueError
    except (ValueError, TypeError, json.JSONDecodeError):
        _write({"ok": False, "code": "SANDBOX_REQUEST_INVALID"})
        return 1

    if request["mode"] == "probe":
        try:
            expected = {"mode", "signal_self", "chmod_target", "landlock_target"}
            if set(request) - expected:
                raise ValueError
            signal_self = request.get("signal_self", False)
            chmod_value = request.get("chmod_target")
            landlock_value = request.get("landlock_target")
            if type(signal_self) is not bool:
                raise ValueError
            if chmod_value is not None:
                chmod_target = Path(chmod_value)
                if not chmod_target.is_absolute() or chmod_target.parent == chmod_target:
                    raise ValueError
                output_dir = str(chmod_target.parent)
            else:
                chmod_target = None
                output_dir = None
            if landlock_value is not None:
                landlock_target = Path(landlock_value)
                if not landlock_target.is_absolute() or landlock_target.parent == landlock_target:
                    raise ValueError
            else:
                landlock_target = None
            abi = install_filesystem_filter(site_dir, output_dir)
            return _probe(
                abi, namespace_ids=namespace_ids,
                signal_self=signal_self, chmod_target=str(chmod_target) if chmod_target else None,
                landlock_target=str(landlock_target) if landlock_target else None,
            )
        except Exception:
            _write({"ok": False, "code": "SANDBOX_PROBE_FAILED"})
            return 1

    expected = {
        "mode", "source", "source_fd", "output", "expected_sha256", "expected_size_bytes",
        "max_file_bytes",
    }
    try:
        if set(request) != expected:
            raise ValueError
        if (not isinstance(request["source"], str) or not Path(request["source"]).is_absolute()
                or type(request["source_fd"]) is not int or request["source_fd"] < 3
                or not isinstance(request["output"], str) or not Path(request["output"]).is_absolute()
                or (request["expected_sha256"] is not None
                    and not isinstance(request["expected_sha256"], str))
                or (request["expected_size_bytes"] is not None
                    and type(request["expected_size_bytes"]) is not int)
                or type(request["max_file_bytes"]) is not int):
            raise ValueError
    except (ValueError, TypeError):
        _write({"ok": False, "code": "SANDBOX_REQUEST_INVALID"})
        return 1

    try:
        landlock_abi = install_filesystem_filter(site_dir, str(Path(request["output"]).parent))
        from kiber_analyst.document_extract import _extract_document_local

        report = _extract_document_local(
            Path(request["source"]),
            Path(request["output"]),
            expected_sha256=request["expected_sha256"],
            expected_size_bytes=request["expected_size_bytes"],
            max_file_bytes=request["max_file_bytes"],
            source_fd=request["source_fd"],
        )
        digest = hashlib.sha256()
        artifact_size = 0
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0)
        descriptor = os.open(request["output"], flags)
        try:
            while True:
                chunk = os.read(descriptor, 64 * 1024)
                if not chunk:
                    break
                artifact_size += len(chunk)
                digest.update(chunk)
        finally:
            os.close(descriptor)
        report["artifact_sha256"] = digest.hexdigest()
        report["artifact_size_bytes"] = artifact_size
        import ctypes

        report["_sandbox_runtime"] = {
            "pid": os.getpid(),
            "seccomp": int(ctypes.CDLL(None, use_errno=True).prctl(21, 0, 0, 0, 0)),
            "landlock_abi": landlock_abi, "namespace_ids": namespace_ids,
        }
    except MemoryError:
        _write({"ok": False, "code": "EXTRACTION_RESOURCE_LIMIT"})
        return 1
    except Exception as exc:
        code = getattr(exc, "code", None)
        if not isinstance(code, str) or not code.isascii() or not code.replace("_", "").isalnum():
            code = "EXTRACTION_FAILED"
        _write({"ok": False, "code": code})
        return 1
    _write({"ok": True, "report": report})
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
