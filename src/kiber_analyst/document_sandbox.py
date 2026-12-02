"""Process boundary and resource policy for untrusted document parsers."""

from __future__ import annotations

import array
import grp
import hashlib
import json
import os
import platform
import resource
import socket
import stat
import sys
import sysconfig
from pathlib import Path
from typing import Any

from kiber_analyst.document_extract import MAX_DOCUMENT_BYTES, MAX_EXTRACTED_TEXT_BYTES
from kiber_analyst.document_sandbox_protocol import IDENTITY_CHALLENGE, SCM_PIDFD

MAX_WALL_SECONDS = 120
MAX_RESPONSE_BYTES = 128 * 1024
MAX_WORKER_MEMORY_BYTES = 1024**3
MAX_WORKER_FILE_BYTES = MAX_EXTRACTED_TEXT_BYTES + 16 * 1024**2
_REQUEST_LIMIT = 16 * 1024
_SANDBOX_SOCKET = Path("/run/kiber-analyst-document-sandbox.sock")
_SAFE_SERVICE_CODES = {
    "SANDBOX_UNAVAILABLE", "SANDBOX_REQUEST_INVALID", "SANDBOX_CALLER_DENIED",
    "SANDBOX_RESPONSE_INVALID", "SANDBOX_BUSY", "EXTRACTION_TIMEOUT",
    "EXTRACTION_RESOURCE_LIMIT", "UNSAFE_FILE", "FILE_TOO_LARGE", "SIZE_MISMATCH",
    "HASH_MISMATCH", "FORMAT_MISMATCH", "INVALID_UTF8", "INVALID_TEXT_CONTENT",
    "PARSER_UNAVAILABLE", "ENCRYPTED_PDF", "PDF_PAGE_LIMIT", "PDF_PARSE_FAILED",
    "DOCX_ENTRY_LIMIT", "DOCX_EXPANSION_LIMIT", "DOCX_COMPRESSION_RATIO", "INVALID_DOCX",
    "DOCX_PARSE_FAILED", "SOURCE_UNREADABLE", "SOURCE_CHANGED", "OUTPUT_EXISTS",
    "EXTRACTION_IO_ERROR", "EXTRACTION_SIZE_LIMIT", "EXTRACTION_FAILED",
    "SANDBOX_PROBE_FAILED", "UNSUPPORTED_FORMAT", "INVALID_FILE_LIMIT",
    "EXTRACTION_ARTIFACT_INVALID",
}
_AARCH64_POLICY = {
    "arch": 0xC00000B7,
    # Union of the previously maintained aliases: keep every deny rule while
    # making kill/tkill/tgkill and xattr mutation rules identical on both.
    "denied": tuple(sorted({
        5, 6, 7, 14, 15, 16, 39, 40, 41, 52, 53, 54, 55, 88, 97, 117,
        129, 130, 131, 138, 143, 144, 145, 146, 147, 149, 151, 152,
        198, 199, 200, 201, 202, 203, 204, 205, 206, 207, 208, 209,
        210, 211, 212, 220, 221, 240, 242, 243, 264, 265, 268, 269,
        270, 271, 281, 282, 283, 284, 285, 286, 287, 288, 412, 424,
        425, 426, 435, 442, 452, 463, 466,
    })),
}


def _seccomp_policy_for_machine(machine: str) -> dict[str, Any] | None:
    """Return the shared ARM64 policy for either platform.machine() alias."""
    if isinstance(machine, str) and machine.lower() in {"aarch64", "arm64"}:
        return _AARCH64_POLICY
    return None


def apply_worker_limits() -> None:
    """Apply hard CPU, address-space, output-file, and descriptor limits."""
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    # CPU and wall limits are independent; the lower CPU budget may end first.
    resource.setrlimit(resource.RLIMIT_CPU, (90, 90))
    resource.setrlimit(resource.RLIMIT_FSIZE, (MAX_WORKER_FILE_BYTES, MAX_WORKER_FILE_BYTES))
    resource.setrlimit(resource.RLIMIT_NOFILE, (64, 64))
    resource.setrlimit(
        resource.RLIMIT_AS, (MAX_WORKER_MEMORY_BYTES, MAX_WORKER_MEMORY_BYTES),
    )


def install_no_network_filter() -> None:
    """Deny network, cross-process, metadata-mutation, and namespace syscalls."""
    if sys.platform != "linux":
        raise RuntimeError("document isolation requires Linux seccomp")

    machine = platform.machine().lower()
    tables = {
        "x86_64": {
            "arch": 0xC000003E,
            "denied": (41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55,
                       56, 57, 58, 59, 62, 90, 91, 92, 93, 94, 101, 129, 132,
                       155, 165, 166, 188, 189, 190, 197, 198, 199, 200, 216,
                       234, 235, 260, 261, 268, 272, 280, 288, 297, 299, 303,
                       304, 307, 308, 310, 311, 322, 425, 426, 435, 442, 452,
                       463, 466),
        },
        "amd64": {
            "arch": 0xC000003E,
            "denied": (41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55,
                       56, 57, 58, 59, 62, 90, 91, 92, 93, 94, 101, 129, 132,
                       155, 165, 166, 188, 189, 190, 197, 198, 199, 200, 216,
                       234, 235, 260, 261, 268, 272, 280, 288, 297, 299, 303,
                       304, 307, 308, 310, 311, 322, 425, 426, 435, 442, 452,
                       463, 466),
        },
    }
    policy = _seccomp_policy_for_machine(machine) or tables.get(machine)
    if policy is None:
        raise RuntimeError("unsupported seccomp architecture")

    import ctypes

    class SockFilter(ctypes.Structure):
        _fields_ = [("code", ctypes.c_ushort), ("jt", ctypes.c_ubyte),
                    ("jf", ctypes.c_ubyte), ("k", ctypes.c_uint32)]

    class SockFprog(ctypes.Structure):
        _fields_ = [("len", ctypes.c_ushort),
                    ("filter", ctypes.POINTER(SockFilter))]

    # Validate the kernel audit architecture before inspecting syscall numbers.
    instructions = [
        (0x20, 0, 0, 4),                  # BPF_LD | BPF_W | BPF_ABS: seccomp_data.arch
        (0x15, 1, 0, policy["arch"]),    # BPF_JMP | BPF_JEQ | BPF_K
        (0x06, 0, 0, 0x80000000),         # SECCOMP_RET_KILL_PROCESS on mismatch
        (0x20, 0, 0, 0),                  # seccomp_data.nr
    ]
    for syscall_number in sorted(set(policy["denied"])):
        instructions.extend([
            (0x15, 0, 1, syscall_number),
            (0x06, 0, 0, 0x00050000 | 1), # SECCOMP_RET_ERRNO | EPERM
        ])
    instructions.append((0x06, 0, 0, 0x7FFF0000))  # SECCOMP_RET_ALLOW
    filters = (SockFilter * len(instructions))(
        *(SockFilter(*instruction) for instruction in instructions)
    )
    program = SockFprog(len(instructions), filters)
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(38, 1, 0, 0, 0) != 0:  # PR_SET_NO_NEW_PRIVS
        raise OSError(ctypes.get_errno(), "PR_SET_NO_NEW_PRIVS failed")
    if libc.prctl(22, 2, ctypes.byref(program), 0, 0) != 0:  # PR_SET_SECCOMP
        raise OSError(ctypes.get_errno(), "PR_SET_SECCOMP failed")


def install_filesystem_filter(site_dir: str, output_dir: str | None) -> int:
    """Restrict parser file access to runtime code and its private output tree."""
    if sys.platform != "linux":
        raise RuntimeError("document filesystem isolation requires Linux Landlock")
    import ctypes

    libc = ctypes.CDLL(None, use_errno=True)
    libc.syscall.restype = ctypes.c_long
    create_nr, add_nr, restrict_nr = 444, 445, 446
    class RulesetAttr(ctypes.Structure):
        _fields_ = [("handled_access_fs", ctypes.c_uint64)]
    class PathBeneathAttr(ctypes.Structure):
        _fields_ = [
            ("allowed_access", ctypes.c_uint64),
            ("parent_fd", ctypes.c_int32),
            ("reserved", ctypes.c_uint32),
        ]

    abi = int(libc.syscall(create_nr, ctypes.c_void_p(), 0, 1))
    if abi < 1:
        raise OSError(ctypes.get_errno(), "Landlock is unavailable")
    execute, write_file, read_file, read_dir = 1, 2, 4, 8
    remove_dir, remove_file = 16, 32
    make_char, make_dir, make_reg, make_sock = 64, 128, 256, 512
    make_fifo, make_block, make_sym, refer, truncate = 1024, 2048, 4096, 8192, 16384
    handled = (execute | write_file | read_file | read_dir | remove_dir | remove_file
               | make_char | make_dir | make_reg | make_sock | make_fifo | make_block | make_sym)
    if abi >= 2:
        handled |= refer
    if abi >= 3:
        handled |= truncate
    ruleset = RulesetAttr(handled)
    ruleset_fd = int(libc.syscall(create_nr, ctypes.byref(ruleset), ctypes.sizeof(ruleset), 0))
    if ruleset_fd < 0:
        raise OSError(ctypes.get_errno(), "Landlock ruleset creation failed")

    read_access = execute | read_file | read_dir
    output_access = read_access | write_file | remove_file | make_reg
    if abi >= 3:
        output_access |= truncate
    rules: dict[Path, int] = {}
    for raw in (site_dir, sysconfig.get_path("stdlib"), sysconfig.get_path("platstdlib"),
                sysconfig.get_path("platlib"), "/lib", "/lib64", "/usr/lib", "/usr/local/lib"):
        if not isinstance(raw, str) or not raw:
            continue
        try:
            resolved = Path(raw).resolve(strict=True)
        except OSError:
            continue
        if resolved.is_dir():
            rules[resolved] = rules.get(resolved, 0) | read_access
    package_root = Path(__file__).resolve().parents[1]
    rules[package_root] = rules.get(package_root, 0) | read_access
    if output_dir is not None:
        output = Path(output_dir).resolve(strict=True)
        if not output.is_dir():
            os.close(ruleset_fd)
            raise OSError("Extraction output directory is unavailable")
        rules[output] = rules.get(output, 0) | output_access

    ancestors: set[Path] = set()
    for path in rules:
        ancestors.update(path.parents)
    for path in ancestors:
        rules.setdefault(path, execute)
    open_fds: list[int] = []
    try:
        for path, access in rules.items():
            path_fd = os.open(path, _opath_flag() | os.O_CLOEXEC)
            open_fds.append(path_fd)
            rule = PathBeneathAttr(access, path_fd, 0)
            if libc.syscall(add_nr, ruleset_fd, 1, ctypes.byref(rule), 0) != 0:
                raise OSError(ctypes.get_errno(), "Landlock path rule creation failed")
        if libc.prctl(38, 1, 0, 0, 0) != 0:
            raise OSError(ctypes.get_errno(), "PR_SET_NO_NEW_PRIVS failed")
        if libc.syscall(restrict_nr, ruleset_fd, 0) != 0:
            raise OSError(ctypes.get_errno(), "Landlock restriction failed")
    finally:
        for path_fd in open_fds:
            os.close(path_fd)
        os.close(ruleset_fd)
    return abi


class DocumentSandboxError(ValueError):
    """Safe, stable error returned by the extraction process boundary."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


def _opath_flag() -> int:
    """Return Python's Linux O_PATH flag or fail closed if it is unavailable."""
    value = getattr(os, "O_PATH", None)
    if type(value) is not int or value <= 0:
        raise DocumentSandboxError(
            "SANDBOX_UNAVAILABLE", "Required filesystem isolation flag is unavailable",
        )
    return value


def _private_regular_file(path: Path) -> os.stat_result:
    try:
        info = path.lstat()
    except OSError as exc:
        raise DocumentSandboxError("UNSAFE_FILE", "Input document is unavailable") from exc
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_nlink != 1:
        raise DocumentSandboxError("UNSAFE_FILE", "Input must be a private regular file")
    return info


def _check_service_socket(path: Path) -> None:
    try:
        info = path.lstat()
        parent = path.parent.lstat()
        expected_gid = grp.getgrnam("kiber-document-sandbox-client").gr_gid
    except (OSError, KeyError) as exc:
        raise DocumentSandboxError("SANDBOX_UNAVAILABLE", "Document sandbox service is unavailable") from exc
    if (not stat.S_ISDIR(parent.st_mode) or parent.st_uid != 0
            or stat.S_IMODE(parent.st_mode) & 0o022
            or not stat.S_ISSOCK(info.st_mode) or info.st_uid != 0
            or stat.S_IMODE(info.st_mode) != 0o660
            or info.st_gid != expected_gid
            or expected_gid not in {*os.getgroups(), os.getegid()}):
        raise DocumentSandboxError("SANDBOX_UNAVAILABLE", "Document sandbox socket is unsafe")


def _call_sandbox_service(request: dict[str, Any], *, source_fd: int | None = None) -> dict[str, Any]:
    raw = json.dumps(request, separators=(",", ":")).encode("utf-8")
    if len(raw) > _REQUEST_LIMIT:
        raise DocumentSandboxError("SANDBOX_REQUEST_INVALID", "Document request is invalid")
    _check_service_socket(_SANDBOX_SOCKET)
    connection = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET | socket.SOCK_CLOEXEC)
    received: list[int] = []
    try:
        connection.settimeout(MAX_WALL_SECONDS + 10)
        connection.connect(str(_SANDBOX_SOCKET))
        challenge, challenge_ancillary, challenge_flags, _address = connection.recvmsg(
            MAX_RESPONSE_BYTES + 1,
            socket.CMSG_SPACE(8 * array.array("i").itemsize),
            getattr(socket, "MSG_CMSG_CLOEXEC", 0),
        )
        challenge_fds: list[int] = []
        try:
            for level, kind, data in challenge_ancillary:
                if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
                    fds = array.array("i")
                    usable = len(data) - len(data) % fds.itemsize
                    fds.frombytes(data[:usable])
                    challenge_fds.extend(fds)
                    if usable != len(data):
                        raise DocumentSandboxError(
                            "SANDBOX_RESPONSE_INVALID", "Document sandbox response is invalid",
                        )
                elif level == socket.SOL_SOCKET and kind == SCM_PIDFD:
                    fds = array.array("i")
                    usable = len(data) - len(data) % fds.itemsize
                    fds.frombytes(data[:usable])
                    challenge_fds.extend(fds)
            if challenge_flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC) or challenge_ancillary:
                raise DocumentSandboxError(
                    "SANDBOX_RESPONSE_INVALID", "Document sandbox response is invalid",
                )
        finally:
            for descriptor in challenge_fds:
                try:
                    os.close(descriptor)
                except OSError:
                    pass
        if challenge != IDENTITY_CHALLENGE:
            try:
                early_result = json.loads(challenge)
            except (UnicodeDecodeError, json.JSONDecodeError, RecursionError):
                early_result = None
            early_code = early_result.get("code") if isinstance(early_result, dict) else None
            if (isinstance(early_result, dict) and early_result.get("ok") is False
                    and isinstance(early_code, str) and early_code in _SAFE_SERVICE_CODES):
                raise DocumentSandboxError(
                    early_code, "Document sandbox request failed",
                )
            raise DocumentSandboxError(
                "SANDBOX_UNAVAILABLE", "Document sandbox identity handshake failed",
            )
        ancillary = []
        if source_fd is not None:
            descriptors = array.array("i", [source_fd])
            ancillary.append((socket.SOL_SOCKET, socket.SCM_RIGHTS, descriptors.tobytes()))
        sent = connection.sendmsg([raw], ancillary)
        if sent != len(raw):
            raise OSError("short sandbox request")
        payload, ancillary_data, flags, _address = connection.recvmsg(
            MAX_RESPONSE_BYTES + 1, socket.CMSG_SPACE(8 * array.array("i").itemsize),
            getattr(socket, "MSG_CMSG_CLOEXEC", 0),
        )
        invalid_ancillary = False
        for level, kind, data in ancillary_data:
            if level != socket.SOL_SOCKET:
                invalid_ancillary = True
                continue
            if kind == socket.SCM_RIGHTS:
                fds = array.array("i")
                usable = len(data) - len(data) % fds.itemsize
                fds.frombytes(data[:usable])
                received.extend(fds)
                invalid_ancillary |= usable != len(data)
            elif kind == SCM_PIDFD:
                fds = array.array("i")
                usable = len(data) - len(data) % fds.itemsize
                fds.frombytes(data[:usable])
                received.extend(fds)
                invalid_ancillary |= len(fds) != 1 or usable != len(data)
            else:
                invalid_ancillary = True
        if flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC) or invalid_ancillary or received:
            raise DocumentSandboxError("SANDBOX_RESPONSE_INVALID", "Document sandbox response is invalid")
        value = json.loads(payload)
    except DocumentSandboxError:
        raise
    except (OSError, ValueError, json.JSONDecodeError, TimeoutError) as exc:
        raise DocumentSandboxError("SANDBOX_UNAVAILABLE", "Document sandbox service did not respond") from exc
    finally:
        for descriptor in received:
            try:
                os.close(descriptor)
            except OSError:
                pass
        connection.close()
    if not isinstance(value, dict) or value.get("ok") not in {True, False}:
        raise DocumentSandboxError("SANDBOX_RESPONSE_INVALID", "Document sandbox response is invalid")
    if value.get("ok") is False:
        code = value.get("code")
        if code not in _SAFE_SERVICE_CODES:
            code = "SANDBOX_RESPONSE_INVALID"
        raise DocumentSandboxError(code, "Document sandbox request failed")
    report = value.get("report")
    if not isinstance(report, dict):
        raise DocumentSandboxError("SANDBOX_RESPONSE_INVALID", "Document sandbox response is invalid")
    return report


def _verify_artifact(path: Path, report: dict[str, Any], source_info: os.stat_result) -> None:
    try:
        info = path.lstat()
    except OSError as exc:
        raise DocumentSandboxError("EXTRACTION_ARTIFACT_INVALID", "Extraction artifact is unavailable") from exc
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_uid != os.geteuid()
        or info.st_nlink != 1
        or stat.S_IMODE(info.st_mode) & 0o077
        or info.st_size > MAX_WORKER_FILE_BYTES
    ):
        raise DocumentSandboxError("EXTRACTION_ARTIFACT_INVALID", "Extraction artifact is unsafe")
    if (
        report.get("source_size_bytes") != source_info.st_size
        or not isinstance(report.get("source_sha256"), str)
        or len(report["source_sha256"]) != 64
        or type(report.get("segment_count")) is not int
        or report["segment_count"] < 0
        or report.get("status") not in {"complete", "partial"}
        or not isinstance(report.get("text_sha256"), str)
        or len(report["text_sha256"]) != 64
        or type(report.get("artifact_size_bytes")) is not int
        or report["artifact_size_bytes"] != info.st_size
        or not isinstance(report.get("artifact_sha256"), str)
        or len(report["artifact_sha256"]) != 64
    ):
        raise DocumentSandboxError("SANDBOX_RESPONSE_INVALID", "Document sandbox response is invalid")
    digest = hashlib.sha256()
    descriptor = os.open(
        path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0),
    )
    try:
        opened = os.fstat(descriptor)
        if ((opened.st_dev, opened.st_ino, opened.st_size, opened.st_mtime_ns, opened.st_ctime_ns)
                != (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)):
            raise DocumentSandboxError("EXTRACTION_ARTIFACT_INVALID", "Extraction artifact changed")
        while True:
            chunk = os.read(descriptor, 64 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    finally:
        os.close(descriptor)
    if digest.hexdigest() != report["artifact_sha256"]:
        raise DocumentSandboxError("EXTRACTION_ARTIFACT_INVALID", "Extraction artifact checksum is invalid")


def extract_isolated(
    source: Path,
    output_jsonl: Path,
    *,
    expected_sha256: str | None,
    expected_size_bytes: int | None,
    max_file_bytes: int,
) -> dict[str, Any]:
    """Execute one fixed extractor in a no-network, resource-limited process."""
    if type(max_file_bytes) is not int or not 1 <= max_file_bytes <= MAX_DOCUMENT_BYTES:
        raise DocumentSandboxError("INVALID_FILE_LIMIT", "File limit is outside the supported range")
    if os.geteuid() == 0:
        raise DocumentSandboxError(
            "SANDBOX_UNAVAILABLE", "Document extraction requires a non-root worker account",
        )
    source = Path(os.path.abspath(source))
    output_jsonl = Path(os.path.abspath(output_jsonl))
    source_info = _private_regular_file(source)
    try:
        descriptor = os.open(
            source, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0),
        )
    except OSError as exc:
        raise DocumentSandboxError("UNSAFE_FILE", "Input document is unavailable") from exc
    try:
        opened_info = os.fstat(descriptor)
        if (
            not stat.S_ISREG(opened_info.st_mode)
            or opened_info.st_nlink != 1
            or (source_info.st_dev, source_info.st_ino)
            != (opened_info.st_dev, opened_info.st_ino)
        ):
            raise DocumentSandboxError("UNSAFE_FILE", "Input file changed while opening")
        if opened_info.st_size > max_file_bytes:
            raise DocumentSandboxError("FILE_TOO_LARGE", "Document exceeds the selected file limit")
        digest = hashlib.sha256()
        while True:
            chunk = os.read(descriptor, 64 * 1024)
            if not chunk:
                break
            digest.update(chunk)
        after_hash = os.fstat(descriptor)
        if (
            (opened_info.st_dev, opened_info.st_ino, opened_info.st_size,
             opened_info.st_mtime_ns, opened_info.st_ctime_ns)
            != (after_hash.st_dev, after_hash.st_ino, after_hash.st_size,
                after_hash.st_mtime_ns, after_hash.st_ctime_ns)
        ):
            raise DocumentSandboxError("SOURCE_CHANGED", "Input changed during verification")
        actual_sha = digest.hexdigest()
        if expected_size_bytes is not None and expected_size_bytes != opened_info.st_size:
            raise DocumentSandboxError("SIZE_MISMATCH", "Document size does not match the upload receipt")
        if expected_sha256 is not None and expected_sha256 != actual_sha:
            raise DocumentSandboxError("HASH_MISMATCH", "Document hash does not match the upload receipt")
        expected_size_bytes = opened_info.st_size
        expected_sha256 = actual_sha
        os.lseek(descriptor, 0, os.SEEK_SET)
        try:
            output_jsonl.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            parent = output_jsonl.parent.resolve(strict=True)
            if parent != output_jsonl.parent:
                raise DocumentSandboxError("EXTRACTION_IO_ERROR", "Extraction output path is unsafe")
            parent_info = parent.lstat()
        except DocumentSandboxError:
            raise
        except OSError as exc:
            raise DocumentSandboxError("EXTRACTION_IO_ERROR", "Extraction output is unavailable") from exc
        if (
            not stat.S_ISDIR(parent_info.st_mode)
            or parent_info.st_uid != os.geteuid()
            or stat.S_IMODE(parent_info.st_mode) & 0o077
        ):
            raise DocumentSandboxError("EXTRACTION_IO_ERROR", "Extraction output directory is unsafe")
        if output_jsonl.exists() or output_jsonl.is_symlink():
            raise DocumentSandboxError("OUTPUT_EXISTS", "Extraction output already exists")
        request = {
            "mode": "extract",
            "source": str(source),
            "format": source.suffix.lower(),
            "output": str(output_jsonl),
            "expected_sha256": expected_sha256,
            "expected_size_bytes": expected_size_bytes,
            "max_file_bytes": max_file_bytes,
        }
        report = _call_sandbox_service(request, source_fd=descriptor)
        _verify_artifact(output_jsonl, report, opened_info)
        if report["source_size_bytes"] != expected_size_bytes:
            raise DocumentSandboxError("SIZE_MISMATCH", "Document size does not match the receipt")
        if report["source_sha256"] != expected_sha256:
            raise DocumentSandboxError("HASH_MISMATCH", "Document hash does not match the receipt")
        report["sandbox"] = {
            "process_isolated": True, "user_namespace": True, "pid_namespace": True,
            "network_namespace": True, "network": "disabled", "filesystem": "landlock",
        }
        return report
    except OSError as exc:
        raise DocumentSandboxError("EXTRACTION_IO_ERROR", "Document extraction could not finish") from exc
    finally:
        os.close(descriptor)


def sandbox_probe() -> dict[str, Any]:
    """Run the fixed service-owned isolation probe without caller-supplied paths or PIDs."""
    response = _call_sandbox_service({"mode": "probe"})
    try:
        child_ids = response.get("namespace_ids")
        current_ids = {
            name: os.readlink(f"/proc/self/ns/{name}") for name in ("user", "pid", "net")
        }
    except (AttributeError, OSError):
        raise DocumentSandboxError(
            "SANDBOX_UNAVAILABLE", "Process namespace isolation could not be verified",
        ) from None
    if (not isinstance(child_ids, dict)
            or any(not isinstance(child_ids.get(name), str) for name in current_ids)):
        raise DocumentSandboxError(
            "SANDBOX_UNAVAILABLE", "Process namespace isolation could not be verified",
        )
    isolation = {name: child_ids[name] != current_ids[name] for name in current_ids}
    if not all(isolation.values()):
        raise DocumentSandboxError(
            "SANDBOX_UNAVAILABLE", "Required process namespaces are not isolated",
        )
    response["namespace_isolated"] = isolation
    return response
