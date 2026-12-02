"""Socket-activated, fixed-purpose broker for the document parser sandbox."""

from __future__ import annotations

import array
import fcntl
import grp
import hashlib
import json
import os
import pwd
import select
import selectors
import signal
import socket
import stat
import struct
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

if __package__:
    from .document_sandbox_protocol import (
        IDENTITY_CHALLENGE,
        SCM_CREDENTIALS,
        SCM_PIDFD,
        SO_PASSCRED,
        SO_PASSPIDFD,
        SO_PEERCRED,
        SO_PEERGROUPS,
        SO_PEERPIDFD,
        pidfd_socket_abi_available,
    )
else:  # The systemd unit executes this fixed file with -I -S.
    import importlib.util

    _protocol_path = Path(__file__).with_name("document_sandbox_protocol.py")
    _protocol_spec = importlib.util.spec_from_file_location(
        "_kiber_document_sandbox_protocol", _protocol_path,
    )
    if _protocol_spec is None or _protocol_spec.loader is None:
        raise ImportError("fixed sandbox protocol module is unavailable")
    _protocol_module = importlib.util.module_from_spec(_protocol_spec)
    sys.modules[_protocol_spec.name] = _protocol_module
    sys.dont_write_bytecode = True
    _protocol_spec.loader.exec_module(_protocol_module)
    IDENTITY_CHALLENGE = _protocol_module.IDENTITY_CHALLENGE
    SCM_CREDENTIALS = _protocol_module.SCM_CREDENTIALS
    SCM_PIDFD = _protocol_module.SCM_PIDFD
    SO_PASSCRED = _protocol_module.SO_PASSCRED
    SO_PASSPIDFD = _protocol_module.SO_PASSPIDFD
    SO_PEERCRED = _protocol_module.SO_PEERCRED
    SO_PEERGROUPS = _protocol_module.SO_PEERGROUPS
    SO_PEERPIDFD = _protocol_module.SO_PEERPIDFD
    pidfd_socket_abi_available = _protocol_module.pidfd_socket_abi_available

CONFIG_PATH = Path("/etc/kiber-analyst/document-sandbox.json")
SOCKET_PATH = Path("/run/kiber-analyst-document-sandbox.sock")
UNSHARE_PATH = Path("/usr/bin/unshare")
APPARMOR_PROFILE = "kiber-analyst-document-sandbox"
STARTUP_CHECK_DIR = Path("/run/kiber-analyst-document-sandbox")
MAX_REQUEST_BYTES = 16 * 1024
MAX_RESPONSE_BYTES = 128 * 1024
MAX_DOCUMENT_BYTES = 4_000_000_000
MAX_WALL_SECONDS = 120
MAX_ACTIVE_PARSERS = 2
MAX_PEER_GROUPS_BYTES = 1024
_SAFE_CODES = {
    "SANDBOX_UNAVAILABLE", "SANDBOX_REQUEST_INVALID", "SANDBOX_CALLER_DENIED",
    "SANDBOX_RESPONSE_INVALID", "SANDBOX_BUSY", "SANDBOX_CONFIG_INVALID",
    "EXTRACTION_TIMEOUT", "EXTRACTION_RESOURCE_LIMIT", "UNSAFE_FILE",
    "FILE_TOO_LARGE", "SIZE_MISMATCH", "HASH_MISMATCH", "FORMAT_MISMATCH",
    "INVALID_UTF8", "INVALID_TEXT_CONTENT", "PARSER_UNAVAILABLE", "ENCRYPTED_PDF",
    "PDF_PAGE_LIMIT", "PDF_PARSE_FAILED", "DOCX_ENTRY_LIMIT", "DOCX_EXPANSION_LIMIT",
    "DOCX_COMPRESSION_RATIO", "INVALID_DOCX", "DOCX_PARSE_FAILED", "SOURCE_UNREADABLE",
    "SOURCE_CHANGED", "OUTPUT_EXISTS", "EXTRACTION_IO_ERROR", "EXTRACTION_SIZE_LIMIT",
    "EXTRACTION_FAILED", "SANDBOX_PROBE_FAILED", "UNSUPPORTED_FORMAT",
    "INVALID_FILE_LIMIT", "EXTRACTION_ARTIFACT_INVALID",
}
_CONFIG_DIAGNOSTIC_CODES = {
    "SANDBOX_CONFIG_INVALID", "SANDBOX_CONFIG_FILE_UNAVAILABLE",
    "SANDBOX_CONFIG_FILE_UNSAFE", "SANDBOX_CONFIG_FILE_CHANGED",
    "SANDBOX_CONFIG_JSON_INVALID", "SANDBOX_CONFIG_SCHEMA_INVALID",
    "SANDBOX_CONFIG_UID_INVALID", "SANDBOX_CONFIG_GID_INVALID",
    "SANDBOX_CONFIG_WORKER_SOCKET_GROUP_INVALID", "SANDBOX_CONFIG_FIELD_INVALID",
    "SANDBOX_CONFIG_PROFILE_INVALID", "SANDBOX_CONFIG_PATH_INVALID",
    "SANDBOX_CONFIG_PATH_UNAVAILABLE", "SANDBOX_CONFIG_EXECUTABLE_UNAVAILABLE",
    "SANDBOX_CONFIG_EXECUTABLE_UNSAFE", "SANDBOX_CONFIG_EXECUTABLE_NOT_EXECUTABLE",
    "SANDBOX_CONFIG_DIRECTORY_UNAVAILABLE", "SANDBOX_CONFIG_DIRECTORY_UNSAFE",
    "SANDBOX_CONFIG_WORKER_PATH_INVALID",
    "SANDBOX_CONFIG_FIXED_RUNTIME_INVALID", "SANDBOX_CONFIG_CODE_TREE_UNSAFE",
    "SANDBOX_CONFIG_UID_MISMATCH",
}
_CONFIG_PATH_KEYS = ("worker_executable", "python_executable", "worker_script", "site_dir")
_CONFIG_PATH_FAILURES = (
    "PARENT_UNAVAILABLE", "PARENT_TYPE_UNSAFE", "PARENT_OWNER_UNSAFE", "PARENT_MODE_UNSAFE",
    "TARGET_UNAVAILABLE", "TARGET_TYPE_UNSAFE", "TARGET_OWNER_UNSAFE", "TARGET_LINKED",
    "TARGET_MODE_UNSAFE",
)
_CONFIG_DIAGNOSTIC_CODES.update(
    f"SANDBOX_CONFIG_{key.upper()}_{failure}"
    for key in _CONFIG_PATH_KEYS
    for failure in _CONFIG_PATH_FAILURES
)
_STARTUP_DIAGNOSTIC_CODES = _CONFIG_DIAGNOSTIC_CODES | {
    "SANDBOX_CONFIG_INVALID", "SANDBOX_SERVICE_IDENTITY_CHECK_FAILED",
    "SANDBOX_SERVICE_IDENTITY_DENIED", "SANDBOX_SOCKET_ACTIVATION_INVALID",
    "SANDBOX_SOCKET_INVALID", "SANDBOX_STARTUP_CHECK_FAILED", "SANDBOX_PROBE_FAILED",
}
_FORMATS = {".txt", ".md", ".markdown", ".pdf", ".docx"}


@dataclass(frozen=True)
class SandboxConfig:
    service_uid: int
    worker_uid: int
    worker_socket_gid: int
    service_cgroup: str
    worker_executable: Path
    python_executable: Path
    worker_script: Path
    site_dir: Path
    data_root: Path
    apparmor_profile: str


class _ConfigValidationError(ValueError):
    def __init__(self, diagnostic_code: str, *, diagnostic_index: int | None = None) -> None:
        super().__init__("SANDBOX_CONFIG_INVALID")
        self.diagnostic_code = diagnostic_code
        self.diagnostic_index = diagnostic_index


@dataclass(frozen=True)
class _ReceivedPacket:
    payload: bytes
    descriptors: list[int]
    credentials: tuple[int, int, int] | None
    pidfd: int | None
    owned_descriptors: list[int]


class _IdentityUnavailable(OSError):
    """Raised when the kernel cannot provide per-connection sender identity."""


def _safe_response(code: str) -> bytes:
    safe_code = code if code in _SAFE_CODES else "SANDBOX_UNAVAILABLE"
    return json.dumps({"ok": False, "code": safe_code}, separators=(",", ":")).encode()


def _startup_failure(code: str, *, diagnostic_index: int | None = None) -> int:
    """Log only a fixed startup code; never emit paths or exception details."""
    safe_code = code if code in _STARTUP_DIAGNOSTIC_CODES else "SANDBOX_STARTUP_CHECK_FAILED"
    if (safe_code == code and "_PARENT_" in code and type(diagnostic_index) is int
            and 0 <= diagnostic_index <= 32):
        safe_code = f"{safe_code}_{diagnostic_index}"
    try:
        sys.stderr.write(safe_code + "\n")
        sys.stderr.flush()
    except OSError:
        pass
    return 1


def _close_fds(descriptors: list[int]) -> None:
    for descriptor in descriptors:
        try:
            os.close(descriptor)
        except OSError:
            pass
    descriptors.clear()


def _read_config(path: Path = CONFIG_PATH) -> SandboxConfig:
    try:
        info = path.lstat()
    except OSError:
        raise _ConfigValidationError("SANDBOX_CONFIG_FILE_UNAVAILABLE") from None
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or info.st_nlink != 1
            or stat.S_IMODE(info.st_mode) & 0o022 or info.st_size > 8192):
        raise _ConfigValidationError("SANDBOX_CONFIG_FILE_UNSAFE")
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    except OSError:
        raise _ConfigValidationError("SANDBOX_CONFIG_FILE_UNAVAILABLE") from None
    try:
        opened = os.fstat(fd)
        if (opened.st_dev, opened.st_ino, opened.st_size, opened.st_mtime_ns) != (
            info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns
        ):
            raise _ConfigValidationError("SANDBOX_CONFIG_FILE_CHANGED")
        raw = os.read(fd, 8193)
    finally:
        os.close(fd)
    try:
        value = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError):
        raise _ConfigValidationError("SANDBOX_CONFIG_JSON_INVALID") from None
    keys = {
        "version", "service_uid", "worker_uid", "worker_socket_gid", "service_cgroup",
        "worker_executable", "python_executable", "worker_script", "site_dir",
        "data_root", "apparmor_profile",
    }
    if not isinstance(value, dict) or set(value) != keys or value.get("version") != 1:
        raise _ConfigValidationError("SANDBOX_CONFIG_SCHEMA_INVALID")
    for key in ("service_uid", "worker_uid"):
        if type(value[key]) is not int or value[key] <= 0:
            raise _ConfigValidationError("SANDBOX_CONFIG_UID_INVALID")
    if type(value["worker_socket_gid"]) is not int or value["worker_socket_gid"] <= 0:
        raise _ConfigValidationError("SANDBOX_CONFIG_GID_INVALID")
    _validate_worker_socket_group(value["worker_uid"], value["worker_socket_gid"])
    for key in ("service_cgroup", "apparmor_profile"):
        if (not isinstance(value[key], str) or not value[key]
                or any(char in value[key] for char in "\x00\r\n")):
            raise _ConfigValidationError("SANDBOX_CONFIG_FIELD_INVALID")
    if value["apparmor_profile"] != APPARMOR_PROFILE:
        raise _ConfigValidationError("SANDBOX_CONFIG_PROFILE_INVALID")

    paths: dict[str, Path] = {}
    for key in ("worker_executable", "python_executable", "worker_script", "site_dir", "data_root"):
        raw_path = value[key]
        if not isinstance(raw_path, str) or not Path(raw_path).is_absolute():
            raise _ConfigValidationError("SANDBOX_CONFIG_PATH_INVALID")
        try:
            paths[key] = Path(raw_path).resolve(strict=True)
        except (OSError, RuntimeError):
            raise _ConfigValidationError("SANDBOX_CONFIG_PATH_UNAVAILABLE") from None
        if str(paths[key]) != raw_path or paths[key] == Path("/"):
            raise _ConfigValidationError("SANDBOX_CONFIG_PATH_INVALID")
    for key in ("worker_executable", "python_executable", "worker_script"):
        try:
            file_info = paths[key].lstat()
        except OSError:
            raise _ConfigValidationError("SANDBOX_CONFIG_EXECUTABLE_UNAVAILABLE") from None
        if (not stat.S_ISREG(file_info.st_mode) or file_info.st_uid != 0
                or file_info.st_nlink != 1 or stat.S_IMODE(file_info.st_mode) & 0o022):
            raise _ConfigValidationError("SANDBOX_CONFIG_EXECUTABLE_UNSAFE")
        if key != "worker_script" and not file_info.st_mode & 0o111:
            raise _ConfigValidationError("SANDBOX_CONFIG_EXECUTABLE_NOT_EXECUTABLE")
    try:
        site_info = paths["site_dir"].lstat()
        data_info = paths["data_root"].lstat()
    except OSError:
        raise _ConfigValidationError("SANDBOX_CONFIG_DIRECTORY_UNAVAILABLE") from None
    if (not stat.S_ISDIR(site_info.st_mode) or site_info.st_uid != 0
            or stat.S_IMODE(site_info.st_mode) & 0o022 or not stat.S_ISDIR(data_info.st_mode)
            or data_info.st_uid != value["worker_uid"]
            or stat.S_IMODE(data_info.st_mode) != 0o700):
        raise _ConfigValidationError("SANDBOX_CONFIG_DIRECTORY_UNSAFE")
    if paths["worker_script"] != paths["site_dir"] / "kiber_analyst" / "document_extract_worker.py":
        raise _ConfigValidationError("SANDBOX_CONFIG_WORKER_PATH_INVALID")
    for key in ("worker_executable", "python_executable", "worker_script", "site_dir"):
        issue = _root_owned_immutable_path_issue(paths[key])
        if issue is not None:
            reason, index = issue
            raise _ConfigValidationError(
                f"SANDBOX_CONFIG_{key.upper()}_{reason}", diagnostic_index=index,
            )
    if (paths["python_executable"] != Path("/usr/bin/python3.12")
            or paths["worker_executable"] != paths["python_executable"]):
        raise _ConfigValidationError("SANDBOX_CONFIG_FIXED_RUNTIME_INVALID")
    if not _root_owned_immutable_tree(paths["site_dir"]):
        raise _ConfigValidationError("SANDBOX_CONFIG_CODE_TREE_UNSAFE")
    if value["service_uid"] != value["worker_uid"]:
        raise _ConfigValidationError("SANDBOX_CONFIG_UID_MISMATCH")
    return SandboxConfig(
        service_uid=value["service_uid"], worker_uid=value["worker_uid"],
        worker_socket_gid=value["worker_socket_gid"], service_cgroup=value["service_cgroup"],
        worker_executable=paths["worker_executable"],
        python_executable=paths["python_executable"], worker_script=paths["worker_script"],
        site_dir=paths["site_dir"], data_root=paths["data_root"],
        apparmor_profile=value["apparmor_profile"],
    )


def _validate_worker_socket_group(worker_uid: int, worker_socket_gid: int) -> None:
    """Require the socket group to be unit-assigned, not an account group."""
    try:
        account = pwd.getpwuid(worker_uid)
        grp.getgrgid(worker_socket_gid)
        account_groups = os.getgrouplist(account.pw_name, account.pw_gid)
    except (KeyError, OSError, OverflowError):
        raise _ConfigValidationError(
            "SANDBOX_CONFIG_WORKER_SOCKET_GROUP_INVALID",
        ) from None
    if worker_socket_gid == account.pw_gid or worker_socket_gid in account_groups:
        raise _ConfigValidationError("SANDBOX_CONFIG_WORKER_SOCKET_GROUP_INVALID")


def _root_owned_immutable_path(path: Path, *, owner_uid: int = 0) -> bool:
    """Require every code-path parent to be root-owned and non-writable by others."""
    return _root_owned_immutable_path_issue(path, owner_uid=owner_uid) is None


def _root_owned_immutable_path_issue(
    path: Path, *, owner_uid: int = 0,
) -> tuple[str, int | None] | None:
    """Return a fixed, non-sensitive reason when a code path is not immutable."""
    for index, parent in enumerate(reversed(path.parents)):
        try:
            info = parent.lstat()
        except OSError:
            return "PARENT_UNAVAILABLE", index
        if not stat.S_ISDIR(info.st_mode):
            return "PARENT_TYPE_UNSAFE", index
        if info.st_uid != owner_uid:
            return "PARENT_OWNER_UNSAFE", index
        if stat.S_IMODE(info.st_mode) & 0o022:
            return "PARENT_MODE_UNSAFE", index
    try:
        info = path.lstat()
    except OSError:
        return "TARGET_UNAVAILABLE", None
    if stat.S_ISDIR(info.st_mode):
        if info.st_uid != owner_uid:
            return "TARGET_OWNER_UNSAFE", None
        if stat.S_IMODE(info.st_mode) & 0o022:
            return "TARGET_MODE_UNSAFE", None
        return None
    if not stat.S_ISREG(info.st_mode):
        return "TARGET_TYPE_UNSAFE", None
    if info.st_uid != owner_uid:
        return "TARGET_OWNER_UNSAFE", None
    if info.st_nlink != 1:
        return "TARGET_LINKED", None
    if stat.S_IMODE(info.st_mode) & 0o022:
        return "TARGET_MODE_UNSAFE", None
    return None


def _root_owned_immutable_tree(root: Path, *, owner_uid: int = 0) -> bool:
    """Reject writable or symlinked installed code anywhere in the import tree."""
    try:
        root_info = root.lstat()
    except OSError:
        return False
    if (not stat.S_ISDIR(root_info.st_mode) or root_info.st_uid != owner_uid
            or stat.S_IMODE(root_info.st_mode) & 0o022):
        return False
    for directory, child_directories, files in os.walk(root, followlinks=False):
        current = Path(directory)
        try:
            info = current.lstat()
        except OSError:
            return False
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid != owner_uid
                or stat.S_IMODE(info.st_mode) & 0o022):
            return False
        for name in [*child_directories, *files]:
            child = current / name
            try:
                info = child.lstat()
            except OSError:
                return False
            if (stat.S_ISLNK(info.st_mode) or info.st_uid != owner_uid
                    or stat.S_IMODE(info.st_mode) & 0o022):
                return False
            if name in child_directories and not stat.S_ISDIR(info.st_mode):
                return False
            if name in files and not stat.S_ISREG(info.st_mode):
                return False
    return True


def _cgroup_for(pid: int) -> str:
    raw = Path(f"/proc/{pid}/cgroup").read_text(encoding="ascii")
    unified = [line[3:] for line in raw.splitlines() if line.startswith("0::")]
    if len(unified) != 1:
        raise ValueError("SANDBOX_CALLER_DENIED")
    return unified[0]


def _kernel_credentials(connection: socket.socket) -> tuple[int, int, int]:
    raw = connection.getsockopt(
        socket.SOL_SOCKET, SO_PEERCRED, struct.calcsize("3i"),
    )
    if len(raw) != struct.calcsize("3i"):
        raise _IdentityUnavailable("SO_PEERCRED is unavailable")
    pid, uid, gid = struct.unpack("3i", raw)
    if pid <= 1 or uid < 0 or gid < 0:
        raise _IdentityUnavailable("invalid peer credentials")
    return pid, uid, gid


def _peer_supplementary_groups(connection: socket.socket) -> tuple[int, ...]:
    """Read the kernel-snapshotted supplementary groups of the connector."""
    try:
        raw = connection.getsockopt(
            socket.SOL_SOCKET, SO_PEERGROUPS, MAX_PEER_GROUPS_BYTES,
        )
    except OSError as exc:
        raise _IdentityUnavailable("SO_PEERGROUPS is unavailable") from exc
    # CPython's getsockopt buffer is capped at 1024 bytes. An exactly full
    # result may be truncated, so reject it rather than authorize from a prefix.
    if (len(raw) >= MAX_PEER_GROUPS_BYTES
            or len(raw) % struct.calcsize("i")):
        raise _IdentityUnavailable("invalid peer group metadata")
    groups = tuple(value[0] for value in struct.iter_unpack("i", raw))
    if any(gid < 0 for gid in groups):
        raise _IdentityUnavailable("invalid peer group metadata")
    return groups


def _peer_pidfd(connection: socket.socket) -> int:
    """Get a pidfd bound by the kernel to the process that connected."""
    raw = connection.getsockopt(
        socket.SOL_SOCKET, SO_PEERPIDFD, struct.calcsize("i"),
    )
    if len(raw) != struct.calcsize("i"):
        raise _IdentityUnavailable("SO_PEERPIDFD is unavailable")
    descriptor = struct.unpack("i", raw)[0]
    if descriptor < 0:
        raise _IdentityUnavailable("invalid peer pidfd")
    try:
        os.set_inheritable(descriptor, False)
    except OSError:
        os.close(descriptor)
        raise
    return descriptor


def _enable_message_identity(connection: socket.socket) -> None:
    """Require kernel credentials and a pidfd for each subsequent packet."""
    if not pidfd_socket_abi_available():
        raise _IdentityUnavailable("pidfd socket ABI is unavailable")
    try:
        connection.setsockopt(socket.SOL_SOCKET, SO_PASSCRED, 1)
        connection.setsockopt(socket.SOL_SOCKET, SO_PASSPIDFD, 1)
    except OSError as exc:
        raise _IdentityUnavailable("kernel sender identity options are unavailable") from exc


def _pidfd_alive(descriptor: int) -> bool:
    try:
        poller = select.poll()
        poller.register(descriptor, select.POLLIN | select.POLLHUP | select.POLLERR)
        return not poller.poll(0)
    except (OSError, ValueError):
        return False


def _peer_authorization_denial(
    connected: tuple[int, int, int], connected_pidfd: int,
    connected_groups: tuple[int, ...] | None,
    sender: tuple[int, int, int] | None, sender_pidfd: int | None,
    config: SandboxConfig,
) -> str | None:
    """Return a fixed, non-sensitive reason when a sender fails authorization.

    SO_PEERCRED binds credentials to connect time. SCM_CREDENTIALS and
    SCM_PIDFD bind the sender of this individual SOCK_SEQPACKET record. The
    pidfds prevent a dead process's numeric PID from being reused to satisfy
    the comparison. A dedicated systemd-only supplementary GID grants socket
    access to the worker unit without inspecting peer procfs credentials.
    """
    if connected_groups is None or sender is None or sender_pidfd is None:
        return "IDENTITY_METADATA_MISSING"
    pid, uid, _gid = connected
    if pid <= 1 or uid != config.worker_uid:
        return "CONNECTED_PEER_INVALID"
    if config.worker_socket_gid not in connected_groups:
        return "WORKER_SOCKET_GROUP_MISSING"
    if sender != connected:
        return "MESSAGE_SENDER_MISMATCH"
    if not _pidfd_alive(connected_pidfd) or not _pidfd_alive(sender_pidfd):
        return "CALLER_EXITED"
    return None


def _peer_allowed(
    connected: tuple[int, int, int], connected_pidfd: int,
    connected_groups: tuple[int, ...] | None,
    sender: tuple[int, int, int] | None, sender_pidfd: int | None,
    config: SandboxConfig,
) -> bool:
    """Authorize the live process that both connected and sent this packet."""
    return _peer_authorization_denial(
        connected, connected_pidfd, connected_groups, sender, sender_pidfd, config,
    ) is None


def _peer_identity_startup_self_test() -> None:
    """Fail startup unless the kernel supplies connect and per-message pidfds."""
    if not pidfd_socket_abi_available():
        raise RuntimeError("SANDBOX_STARTUP_CHECK_FAILED")
    receiver, sender = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    connected_pidfd: int | None = None
    packet: _ReceivedPacket | None = None
    try:
        receiver.settimeout(2)
        sender.settimeout(2)
        _enable_message_identity(receiver)
        connected = _kernel_credentials(receiver)
        connected_groups = _peer_supplementary_groups(receiver)
        connected_pidfd = _peer_pidfd(receiver)
        if receiver.send(IDENTITY_CHALLENGE) != len(IDENTITY_CHALLENGE):
            raise RuntimeError("SANDBOX_STARTUP_CHECK_FAILED")
        if sender.recv(len(IDENTITY_CHALLENGE) + 1) != IDENTITY_CHALLENGE:
            raise RuntimeError("SANDBOX_STARTUP_CHECK_FAILED")
        if sender.send(b"identity-self-test") != len(b"identity-self-test"):
            raise RuntimeError("SANDBOX_STARTUP_CHECK_FAILED")
        packet = _read_packet(receiver)
        if (packet.payload != b"identity-self-test"
                or connected != packet.credentials
                or connected[1] != os.geteuid()
                or set(connected_groups) != set(os.getgroups())
                or not _pidfd_alive(connected_pidfd)
                or packet.pidfd is None
                or not _pidfd_alive(packet.pidfd)):
            raise RuntimeError("SANDBOX_STARTUP_CHECK_FAILED")
    except (OSError, ValueError):
        raise RuntimeError("SANDBOX_STARTUP_CHECK_FAILED") from None
    finally:
        if packet is not None:
            _close_fds(packet.owned_descriptors)
        if connected_pidfd is not None:
            _close_fds([connected_pidfd])
        receiver.close()
        sender.close()


def _service_allowed(config: SandboxConfig) -> bool:
    if os.geteuid() != config.service_uid:
        return False
    try:
        profile = Path("/proc/self/attr/current").read_text(encoding="ascii").strip()
        profile_name = profile.removesuffix(" (enforce)")
        return (_cgroup_for(os.getpid()) == config.service_cgroup
                and profile_name == config.apparmor_profile)
    except (OSError, ValueError):
        return False


def _inside(path: Path, root: Path) -> bool:
    return path == root or root in path.parents


def _validate_path(path_value: Any, root: Path, *, must_exist: bool) -> Path:
    if not isinstance(path_value, str) or not Path(path_value).is_absolute():
        raise ValueError("SANDBOX_REQUEST_INVALID")
    path = Path(path_value)
    if ".." in path.parts or "\x00" in path_value:
        raise ValueError("SANDBOX_REQUEST_INVALID")
    resolved = path.resolve(strict=must_exist)
    if resolved != path or not _inside(resolved, root):
        raise ValueError("SANDBOX_REQUEST_INVALID")
    return resolved


def _stat_snapshot(info: os.stat_result) -> tuple[int, int, int, int, int, int, int, int, int]:
    return (
        info.st_dev, info.st_ino, info.st_mode, info.st_uid, info.st_gid, info.st_nlink,
        info.st_size, info.st_mtime_ns, info.st_ctime_ns,
    )


def _hash_descriptor(
    descriptor: int, *, max_bytes: int,
) -> tuple[str, os.stat_result]:
    import hashlib

    before = os.fstat(descriptor)
    if before.st_size > max_bytes:
        raise ValueError("FILE_TOO_LARGE")
    digest = hashlib.sha256()
    offset = 0
    while offset <= max_bytes:
        chunk = os.pread(descriptor, min(64 * 1024, max_bytes + 1 - offset), offset)
        if not chunk:
            break
        digest.update(chunk)
        offset += len(chunk)
        if offset > max_bytes:
            raise ValueError("FILE_TOO_LARGE")
    after = os.fstat(descriptor)
    if _stat_snapshot(before) != _stat_snapshot(after) or offset != after.st_size:
        raise ValueError("SOURCE_CHANGED")
    return digest.hexdigest(), after


def _validate_request(
    raw: bytes, fds: list[int], config: SandboxConfig,
) -> tuple[dict[str, Any], int | None]:
    if len(raw) > MAX_REQUEST_BYTES:
        raise ValueError("SANDBOX_REQUEST_INVALID")
    request = json.loads(raw)
    if not isinstance(request, dict):
        raise ValueError("SANDBOX_REQUEST_INVALID")
    mode = request.get("mode")
    if not isinstance(mode, str) or mode not in {"extract", "probe"}:
        raise ValueError("SANDBOX_REQUEST_INVALID")
    if mode == "probe":
        if set(request) != {"mode"} or fds:
            raise ValueError("SANDBOX_REQUEST_INVALID")
        return request, None

    expected = {
        "mode", "source", "format", "output", "expected_sha256", "expected_size_bytes",
        "max_file_bytes",
    }
    if set(request) != expected or len(fds) != 1:
        raise ValueError("SANDBOX_REQUEST_INVALID")
    suffix = request["format"]
    if not isinstance(suffix, str) or suffix not in _FORMATS:
        raise ValueError("UNSUPPORTED_FORMAT")
    source = _validate_path(request["source"], config.data_root, must_exist=True)
    if not (_inside(source, config.data_root / "document-uploads")
            or _inside(source, config.data_root / "document-store")):
        raise ValueError("SANDBOX_REQUEST_INVALID")
    source_info = source.lstat()
    if (not stat.S_ISREG(source_info.st_mode) or source_info.st_uid != config.worker_uid
            or source_info.st_nlink != 1 or stat.S_IMODE(source_info.st_mode) & 0o077):
        raise ValueError("UNSAFE_FILE")
    output = _validate_path(request["output"], config.data_root, must_exist=False)
    output_parent = output.parent
    if not _inside(output_parent, config.data_root / "document-work"):
        raise ValueError("SANDBOX_REQUEST_INVALID")
    parent_info = output_parent.lstat()
    if (not stat.S_ISDIR(parent_info.st_mode) or parent_info.st_uid != config.worker_uid
            or stat.S_IMODE(parent_info.st_mode) != 0o700):
        raise ValueError("SANDBOX_REQUEST_INVALID")
    descriptor = fds[0]
    opened = os.fstat(descriptor)
    flags = fcntl.fcntl(descriptor, fcntl.F_GETFL)
    if (not stat.S_ISREG(opened.st_mode) or opened.st_uid != config.worker_uid
            or opened.st_nlink != 1 or stat.S_IMODE(opened.st_mode) & 0o077
            or flags & os.O_ACCMODE != os.O_RDONLY
            or flags & getattr(os, "O_PATH", 0)):
        raise ValueError("UNSAFE_FILE")
    if (source_info.st_dev, source_info.st_ino) != (opened.st_dev, opened.st_ino):
        raise ValueError("UNSAFE_FILE")

    limit = request["max_file_bytes"]
    if type(limit) is not int or not 1 <= limit <= MAX_DOCUMENT_BYTES:
        raise ValueError("INVALID_FILE_LIMIT")
    if opened.st_size > limit:
        raise ValueError("FILE_TOO_LARGE")
    expected_size = request["expected_size_bytes"]
    if type(expected_size) is not int or expected_size < 0:
        raise ValueError("SANDBOX_REQUEST_INVALID")
    if expected_size != opened.st_size:
        raise ValueError("SIZE_MISMATCH")
    expected_sha = request["expected_sha256"]
    if (not isinstance(expected_sha, str) or len(expected_sha) != 64
            or any(char not in "0123456789abcdef" for char in expected_sha)):
        raise ValueError("SANDBOX_REQUEST_INVALID")
    if _stat_snapshot(source_info) != _stat_snapshot(opened):
        raise ValueError("SOURCE_CHANGED")
    actual_sha, hashed = _hash_descriptor(descriptor, max_bytes=limit)
    if _stat_snapshot(opened) != _stat_snapshot(hashed):
        raise ValueError("SOURCE_CHANGED")
    if actual_sha != expected_sha:
        raise ValueError("HASH_MISMATCH")
    if output.exists() or output.is_symlink():
        raise ValueError("OUTPUT_EXISTS")
    os.lseek(descriptor, 0, os.SEEK_SET)
    request["source_path"] = str(source)
    request["source_fd"] = descriptor
    request["source"] = f"/kiber-input{suffix}"
    return request, descriptor


def _read_packet(connection: socket.socket) -> _ReceivedPacket:
    int_size = array.array("i").itemsize
    ancillary_size = (
        socket.CMSG_SPACE(8 * int_size)
        + socket.CMSG_SPACE(struct.calcsize("iII"))
        + socket.CMSG_SPACE(int_size)
    )
    flags_arg = getattr(socket, "MSG_CMSG_CLOEXEC", 0)
    payload, ancillary, flags, _address = connection.recvmsg(
        MAX_REQUEST_BYTES + 1, ancillary_size, flags_arg,
    )
    received: list[int] = []
    rights: list[int] = []
    invalid_control = False
    credentials: tuple[int, int, int] | None = None
    pidfd: int | None = None
    credentials_seen = False
    for level, kind, data in ancillary:
        if level != socket.SOL_SOCKET:
            invalid_control = True
            continue
        if kind == socket.SCM_RIGHTS:
            descriptors = array.array("i")
            usable = len(data) - (len(data) % descriptors.itemsize)
            descriptors.frombytes(data[:usable])
            rights.extend(descriptors)
            received.extend(descriptors)
            if usable != len(data):
                invalid_control = True
        elif kind == SCM_CREDENTIALS:
            if credentials_seen or len(data) != struct.calcsize("iII"):
                invalid_control = True
            else:
                credentials_seen = True
                values = struct.unpack("iII", data)
                if values[0] <= 1:
                    # A packet queued before SO_PASSCRED was enabled can carry
                    # the kernel's placeholder credentials. Treat it as an
                    # unauthenticated sender rather than malformed protocol.
                    credentials = None
                else:
                    credentials = values
        elif kind == SCM_PIDFD:
            descriptors = array.array("i")
            usable = len(data) - (len(data) % descriptors.itemsize)
            descriptors.frombytes(data[:usable])
            received.extend(descriptors)
            if pidfd is not None or len(descriptors) != 1 or usable != len(data):
                invalid_control = True
            elif descriptors:
                pidfd = descriptors[0]
        else:
            invalid_control = True
    if flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC) or invalid_control:
        _close_fds(received)
        raise ValueError("SANDBOX_REQUEST_INVALID")
    return _ReceivedPacket(payload, rights, credentials, pidfd, received)


def _run_parser(request: dict[str, Any], source_fd: int | None, config: SandboxConfig) -> bytes:
    command = _parser_command(config)
    try:
        executable = UNSHARE_PATH.lstat()
        if (not stat.S_ISREG(executable.st_mode) or executable.st_uid != 0
                or executable.st_nlink != 1 or stat.S_IMODE(executable.st_mode) & 0o022
                or UNSHARE_PATH.resolve(strict=True) != UNSHARE_PATH):
            return _safe_response("SANDBOX_UNAVAILABLE")
    except OSError:
        return _safe_response("SANDBOX_UNAVAILABLE")
    try:
        process = subprocess.Popen(
            command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            cwd="/", env=_parser_environment(), close_fds=True,
            pass_fds=(source_fd,) if source_fd is not None else (), start_new_session=True,
        )
    except OSError:
        return _safe_response("SANDBOX_UNAVAILABLE")
    if request["mode"] == "extract":
        worker_request = {
            "mode": "extract", "source": request["source"], "source_fd": source_fd,
            "output": request["output"], "expected_sha256": request["expected_sha256"],
            "expected_size_bytes": request["expected_size_bytes"],
            "max_file_bytes": request["max_file_bytes"],
        }
    else:
        worker_request = request
    body = json.dumps(worker_request, separators=(",", ":")).encode() + b"\n"
    output = bytearray()
    deadline = time.monotonic() + MAX_WALL_SECONDS
    selector = selectors.DefaultSelector()
    try:
        assert process.stdin is not None and process.stdout is not None
        process.stdin.write(body)
        process.stdin.close()
        os.set_blocking(process.stdout.fileno(), False)
        selector.register(process.stdout, selectors.EVENT_READ)
        while selector.get_map():
            wait = deadline - time.monotonic()
            if wait <= 0 or not selector.select(wait):
                raise TimeoutError
            chunk = os.read(
                process.stdout.fileno(), min(64 * 1024, MAX_RESPONSE_BYTES + 1 - len(output)),
            )
            if not chunk:
                selector.unregister(process.stdout)
                continue
            output.extend(chunk)
            if len(output) > MAX_RESPONSE_BYTES:
                raise ValueError("SANDBOX_RESPONSE_INVALID")
        process.wait(timeout=max(0, deadline - time.monotonic()))
    except TimeoutError:
        _kill_group(process)
        return _safe_response("EXTRACTION_TIMEOUT")
    except (OSError, ValueError, subprocess.TimeoutExpired):
        _kill_group(process)
        return _safe_response("SANDBOX_RESPONSE_INVALID")
    finally:
        selector.close()
        if process.stdin is not None and not process.stdin.closed:
            process.stdin.close()
        if process.stdout is not None:
            process.stdout.close()
    if process.returncode != 0 and not output:
        return _safe_response("SANDBOX_UNAVAILABLE")
    try:
        value = json.loads(output)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return _safe_response("SANDBOX_RESPONSE_INVALID")
    if not isinstance(value, dict) or value.get("ok") not in {True, False}:
        return _safe_response("SANDBOX_RESPONSE_INVALID")
    if value.get("ok") is False and value.get("code") not in _SAFE_CODES:
        return _safe_response("SANDBOX_RESPONSE_INVALID")
    if value.get("ok") is True and not isinstance(value.get("report"), dict):
        return _safe_response("SANDBOX_RESPONSE_INVALID")
    if request["mode"] == "extract" and value.get("ok") is True:
        report = value["report"]
        runtime = report.pop("_sandbox_runtime", None)
        try:
            parent_namespaces = {
                name: os.readlink(f"/proc/self/ns/{name}") for name in ("user", "pid", "net")
            }
        except OSError:
            return _safe_response("SANDBOX_UNAVAILABLE")
        child_namespaces = runtime.get("namespace_ids") if isinstance(runtime, dict) else None
        if (not isinstance(runtime, dict) or runtime.get("pid") != 1
                or runtime.get("seccomp") != 2
                or type(runtime.get("landlock_abi")) is not int
                or runtime["landlock_abi"] < 1
                or not isinstance(child_namespaces, dict)
                or any(not isinstance(child_namespaces.get(name), str)
                       or child_namespaces[name] == parent_namespaces[name]
                       for name in parent_namespaces)):
            return _safe_response("SANDBOX_UNAVAILABLE")
    return json.dumps(value, separators=(",", ":")).encode()


def _parser_command(config: SandboxConfig) -> list[str]:
    return [
        str(UNSHARE_PATH), "--user", "--map-root-user", "--pid", "--fork", "--net",
        "--kill-child", "--", str(config.python_executable), "-I", "-S",
        str(config.worker_script),
    ]


def _parser_environment() -> dict[str, str]:
    return {
        "HOME": "/nonexistent", "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8",
        "PATH": "/usr/bin:/bin", "PYTHONDONTWRITEBYTECODE": "1",
    }


def _kill_group(process: subprocess.Popen[bytes]) -> None:
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    process.wait()


def _decode_parser_response(payload: bytes) -> dict[str, Any]:
    try:
        value = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeError("SANDBOX_STARTUP_CHECK_FAILED") from exc
    if not isinstance(value, dict) or value.get("ok") is not True:
        raise RuntimeError("SANDBOX_STARTUP_CHECK_FAILED")
    report = value.get("report")
    if not isinstance(report, dict):
        raise RuntimeError("SANDBOX_STARTUP_CHECK_FAILED")
    return report


def _run_isolation_probe(
    config: SandboxConfig, directory: Path, namespace_ids: dict[str, str],
) -> dict[str, Any]:
    chmod_target = directory / "protected.txt"
    descriptor = os.open(
        chmod_target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC, 0o600,
    )
    try:
        os.write(descriptor, b"metadata probe\n")
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    report = _decode_parser_response(_run_parser(
        {
            "mode": "probe", "signal_self": True,
            "chmod_target": str(chmod_target), "landlock_target": str(CONFIG_PATH),
        },
        None, config,
    ))
    child_namespaces = report.get("namespace_ids")
    required = (
        report.get("seccomp") == 2
        and report.get("socket_denied") is True
        and report.get("filesystem_denied") is True
        and report.get("signal_denied") is True
        and report.get("metadata_change_denied") is True
        and type(report.get("landlock_abi")) is int
        and report["landlock_abi"] >= 1
        and report.get("memory_limit_bytes") == 1024**3
        and report.get("cpu_limit_seconds") == 90
        and type(report.get("file_limit_bytes")) is int
        and report["file_limit_bytes"] >= 512 * 1024 * 1024
        and report.get("inherited_test_secret") is False
        and isinstance(child_namespaces, dict)
        and all(
            isinstance(child_namespaces.get(name), str)
            and child_namespaces[name] != namespace_ids[name]
            for name in namespace_ids
        )
        and stat.S_IMODE(chmod_target.lstat().st_mode) == 0o600
    )
    if not required:
        raise RuntimeError("SANDBOX_PROBE_FAILED")
    return report


def _startup_self_test(config: SandboxConfig) -> None:
    """Prove the fixed child sandbox before the socket accepts worker requests."""
    runtime_info = STARTUP_CHECK_DIR.lstat()
    if (not stat.S_ISDIR(runtime_info.st_mode) or runtime_info.st_uid != config.service_uid
            or stat.S_IMODE(runtime_info.st_mode) != 0o700):
        raise RuntimeError("SANDBOX_STARTUP_CHECK_FAILED")

    namespace_ids = {
        name: os.readlink(f"/proc/self/ns/{name}") for name in ("user", "pid", "net")
    }
    probe_text = b"kiber document sandbox self-check\n"
    with tempfile.TemporaryDirectory(prefix="check-", dir=STARTUP_CHECK_DIR) as temporary:
        directory = Path(temporary)
        source = directory / "input.txt"
        output = directory / "segments.jsonl"
        _run_isolation_probe(config, directory, namespace_ids)
        descriptor = os.open(
            source, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC, 0o600,
        )
        try:
            os.write(descriptor, probe_text)
            os.fsync(descriptor)
        finally:
            os.close(descriptor)

        source_fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
        try:
            source_info = os.fstat(source_fd)
            source_digest = hashlib.sha256(probe_text).hexdigest()
            extraction_payload = _run_parser(
                {
                    "mode": "extract", "source": "/kiber-sandbox-self-check.txt",
                    "format": ".txt", "output": str(output),
                    "expected_sha256": source_digest,
                    "expected_size_bytes": len(probe_text), "max_file_bytes": 1024,
                },
                source_fd, config,
            )
            extracted = _decode_parser_response(extraction_payload)
            artifact_info = output.lstat()
            source_after = os.fstat(source_fd)
            if (not stat.S_ISREG(artifact_info.st_mode) or artifact_info.st_uid != config.service_uid
                    or artifact_info.st_nlink != 1 or stat.S_IMODE(artifact_info.st_mode) & 0o077
                    or artifact_info.st_size > 4096
                    or (source_info.st_dev, source_info.st_ino, source_info.st_size)
                    != (source_after.st_dev, source_after.st_ino, source_after.st_size)):
                raise RuntimeError("SANDBOX_STARTUP_CHECK_FAILED")
            artifact = output.read_bytes()
            rows = [json.loads(line) for line in artifact.splitlines()]
            if (extracted.get("status") != "complete" or extracted.get("segment_count") != 1
                    or extracted.get("source_size_bytes") != len(probe_text)
                    or extracted.get("source_sha256") != source_digest
                    or extracted.get("artifact_sha256") != hashlib.sha256(artifact).hexdigest()
                    or extracted.get("artifact_size_bytes") != len(artifact)
                    or len(rows) != 1 or rows[0].get("text") != probe_text.decode()):
                raise RuntimeError("SANDBOX_STARTUP_CHECK_FAILED")
        finally:
            os.close(source_fd)


def serve_connection(connection: socket.socket, config: SandboxConfig) -> None:
    descriptors: list[int] = []
    connected_pidfd: int | None = None
    try:
        connection.settimeout(5)
        _enable_message_identity(connection)
        connected = _kernel_credentials(connection)
        connected_groups = _peer_supplementary_groups(connection)
        connected_pidfd = _peer_pidfd(connection)
        if connection.send(IDENTITY_CHALLENGE) != len(IDENTITY_CHALLENGE):
            raise _IdentityUnavailable("could not send identity challenge")
        packet = _read_packet(connection)
        descriptors = packet.owned_descriptors
        denial = _peer_authorization_denial(
            connected, connected_pidfd, connected_groups, packet.credentials,
            packet.pidfd, config,
        )
        if denial is not None:
            sys.stderr.write(f"SANDBOX_CALLER_DENIED_{denial}\n")
            sys.stderr.flush()
            connection.send(_safe_response("SANDBOX_CALLER_DENIED"))
            return
        request, source_fd = _validate_request(packet.payload, packet.descriptors, config)
        if request["mode"] == "probe":
            namespace_ids = {
                name: os.readlink(f"/proc/self/ns/{name}") for name in ("user", "pid", "net")
            }
            with tempfile.TemporaryDirectory(prefix="probe-", dir=STARTUP_CHECK_DIR) as temporary:
                report = _run_isolation_probe(config, Path(temporary), namespace_ids)
            response = json.dumps({"ok": True, "report": report}, separators=(",", ":")).encode()
        else:
            response = _run_parser(request, source_fd, config)
        connection.send(response)
    except _IdentityUnavailable:
        try:
            connection.send(_safe_response("SANDBOX_UNAVAILABLE"))
        except OSError:
            pass
    except (TypeError, ValueError) as exc:
        code = str(exc)
        if code not in _SAFE_CODES:
            code = "SANDBOX_REQUEST_INVALID"
        try:
            connection.send(_safe_response(code))
        except OSError:
            pass
    except RuntimeError:
        try:
            connection.send(_safe_response("SANDBOX_PROBE_FAILED"))
        except OSError:
            pass
    except OSError:
        try:
            connection.send(_safe_response("SANDBOX_UNAVAILABLE"))
        except OSError:
            pass
    finally:
        _close_fds(descriptors)
        if connected_pidfd is not None:
            _close_fds([connected_pidfd])
        connection.close()


def _serve_and_release(connection: socket.socket, config: SandboxConfig, slots: threading.BoundedSemaphore) -> None:
    try:
        serve_connection(connection, config)
    finally:
        slots.release()


def main() -> int:
    if len(sys.argv) != 1:
        return 2
    try:
        config = _read_config()
    except Exception as exc:
        code = getattr(exc, "diagnostic_code", "SANDBOX_CONFIG_INVALID")
        if code not in _CONFIG_DIAGNOSTIC_CODES:
            code = "SANDBOX_CONFIG_INVALID"
        diagnostic_index = (
            exc.diagnostic_index if isinstance(exc, _ConfigValidationError) else None
        )
        return _startup_failure(code, diagnostic_index=diagnostic_index)
    try:
        if not _service_allowed(config):
            return _startup_failure("SANDBOX_SERVICE_IDENTITY_DENIED")
    except Exception:
        return _startup_failure("SANDBOX_SERVICE_IDENTITY_CHECK_FAILED")
    if (os.environ.get("LISTEN_PID") != str(os.getpid())
            or os.environ.get("LISTEN_FDS") != "1"):
        return _startup_failure("SANDBOX_SOCKET_ACTIVATION_INVALID")
    try:
        listener = socket.socket(fileno=3)
        if (listener.family != socket.AF_UNIX
                or listener.getsockopt(socket.SOL_SOCKET, socket.SO_TYPE) != socket.SOCK_SEQPACKET
                or not listener.getsockopt(socket.SOL_SOCKET, socket.SO_ACCEPTCONN)):
            return _startup_failure("SANDBOX_SOCKET_INVALID")
    except Exception:
        return _startup_failure("SANDBOX_SOCKET_INVALID")
    os.environ.clear()
    os.environ.update({"HOME": "/nonexistent", "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8",
                       "PATH": "/usr/bin:/bin", "PYTHONDONTWRITEBYTECODE": "1"})
    try:
        _peer_identity_startup_self_test()
        _startup_self_test(config)
    except Exception as exc:
        code = str(exc)
        if code not in {"SANDBOX_STARTUP_CHECK_FAILED", "SANDBOX_PROBE_FAILED"}:
            code = "SANDBOX_STARTUP_CHECK_FAILED"
        return _startup_failure(code)
    slots = threading.BoundedSemaphore(MAX_ACTIVE_PARSERS)
    while True:
        try:
            connection, _ = listener.accept()
        except OSError:
            continue
        if not slots.acquire(blocking=False):
            try:
                connection.send(_safe_response("SANDBOX_BUSY"))
            except OSError:
                pass
            connection.close()
            continue
        threading.Thread(
            target=_serve_and_release, args=(connection, config, slots), daemon=True,
        ).start()


if __name__ == "__main__":
    raise SystemExit(main())
