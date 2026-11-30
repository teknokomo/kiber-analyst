"""Process boundary and resource policy for untrusted document parsers."""

from __future__ import annotations

import hashlib
import json
import os
import platform
import resource
import selectors
import signal
import stat
import subprocess
import sys
import sysconfig
import time
from pathlib import Path
from typing import Any

from kiber_analyst.document_extract import MAX_DOCUMENT_BYTES, MAX_EXTRACTED_TEXT_BYTES

MAX_WALL_SECONDS = 120
MAX_RESPONSE_BYTES = 128 * 1024
MAX_WORKER_MEMORY_BYTES = 1024**3
MAX_WORKER_FILE_BYTES = MAX_EXTRACTED_TEXT_BYTES + 16 * 1024**2
_REQUEST_LIMIT = 16 * 1024


def apply_worker_limits() -> None:
    """Apply hard CPU, address-space, output-file, and descriptor limits."""
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    resource.setrlimit(resource.RLIMIT_CPU, (90, 90))
    resource.setrlimit(resource.RLIMIT_FSIZE, (MAX_WORKER_FILE_BYTES, MAX_WORKER_FILE_BYTES))
    resource.setrlimit(resource.RLIMIT_NOFILE, (64, 64))
    resource.setrlimit(
        resource.RLIMIT_AS, (MAX_WORKER_MEMORY_BYTES, MAX_WORKER_MEMORY_BYTES),
    )


def install_no_network_filter() -> None:
    """Deny socket, process creation, and exec syscalls using Linux seccomp."""
    if sys.platform != "linux":
        raise RuntimeError("document isolation requires Linux seccomp")

    machine = platform.machine().lower()
    tables = {
        "x86_64": {
            "arch": 0xC000003E,
            "socket": (41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55,
                       288, 299, 307, 425, 426, 435, 56, 57, 58, 59, 322),
        },
        "amd64": {
            "arch": 0xC000003E,
            "socket": (41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55,
                       288, 299, 307, 425, 426, 435, 56, 57, 58, 59, 322),
        },
        "aarch64": {
            "arch": 0xC00000B7,
            "socket": (198, 199, 200, 201, 202, 203, 204, 205, 206, 207, 208, 209,
                       210, 211, 212, 242, 243, 269, 425, 426, 435, 220, 221, 281),
        },
        "arm64": {
            "arch": 0xC00000B7,
            "socket": (198, 199, 200, 201, 202, 203, 204, 205, 206, 207, 208, 209,
                       210, 211, 212, 242, 243, 269, 425, 426, 435, 220, 221, 281),
        },
    }
    policy = tables.get(machine)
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
    for syscall_number in sorted(set(policy["socket"])):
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
            path_fd = os.open(path, getattr(os, "O_PATH", 0o10000000) | os.O_CLOEXEC)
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


def _private_regular_file(path: Path) -> os.stat_result:
    try:
        info = path.lstat()
    except OSError as exc:
        raise DocumentSandboxError("UNSAFE_FILE", "Input document is unavailable") from exc
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_nlink != 1:
        raise DocumentSandboxError("UNSAFE_FILE", "Input must be a private regular file")
    return info


def _worker_path() -> Path:
    path = Path(__file__).with_name("document_extract_worker.py")
    try:
        info = path.lstat()
        resolved = path.resolve(strict=True)
    except OSError as exc:
        raise DocumentSandboxError("SANDBOX_UNAVAILABLE", "Document sandbox is unavailable") from exc
    if not stat.S_ISREG(info.st_mode) or info.st_uid not in {0, os.geteuid()} or resolved != path:
        raise DocumentSandboxError("SANDBOX_UNAVAILABLE", "Document sandbox is unavailable")
    return path


def _request_bytes(
    source: Path,
    output: Path,
    *,
    source_fd: int,
    expected_sha256: str | None,
    expected_size_bytes: int | None,
    max_file_bytes: int,
) -> bytes:
    payload = {
        "source": str(source),
        "source_fd": source_fd,
        "output": str(output),
        "expected_sha256": expected_sha256,
        "expected_size_bytes": expected_size_bytes,
        "max_file_bytes": max_file_bytes,
    }
    raw = json.dumps(payload, separators=(",", ":")).encode("utf-8") + b"\n"
    if len(raw) > _REQUEST_LIMIT:
        raise DocumentSandboxError("SANDBOX_REQUEST_INVALID", "Document request is invalid")
    return raw


def _run_worker(
    args: list[str], request: bytes, *, timeout: int, pass_fds: tuple[int, ...] = (),
) -> dict[str, Any]:
    site_dir = sysconfig.get_paths().get("purelib")
    if not isinstance(site_dir, str) or not Path(site_dir).is_absolute():
        raise DocumentSandboxError("SANDBOX_UNAVAILABLE", "Document sandbox is unavailable")
    command = [
        sys.executable, "-I", "-S", str(_worker_path()),
        "--site-dir", site_dir, *args,
    ]
    try:
        process = subprocess.Popen(
            command,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            cwd="/",
            env={"HOME": "/nonexistent", "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8", "PATH": "/usr/bin:/bin"},
            close_fds=True,
            pass_fds=pass_fds,
            start_new_session=True,
        )
    except OSError as exc:
        raise DocumentSandboxError("SANDBOX_UNAVAILABLE", "Document sandbox could not start") from exc
    stdout = bytearray()
    deadline = time.monotonic() + timeout
    selector = selectors.DefaultSelector()
    try:
        if process.stdin is None or process.stdout is None:
            raise DocumentSandboxError("SANDBOX_UNAVAILABLE", "Document sandbox pipes are unavailable")
        process.stdin.write(request)
        process.stdin.close()
        os.set_blocking(process.stdout.fileno(), False)
        selector.register(process.stdout, selectors.EVENT_READ)
        while selector.get_map():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError
            events = selector.select(remaining)
            if not events:
                raise TimeoutError
            for key, _mask in events:
                chunk = os.read(key.fd, min(64 * 1024, MAX_RESPONSE_BYTES + 1 - len(stdout)))
                if not chunk:
                    selector.unregister(key.fileobj)
                    continue
                stdout.extend(chunk)
                if len(stdout) > MAX_RESPONSE_BYTES:
                    raise DocumentSandboxError(
                        "SANDBOX_RESPONSE_INVALID", "Document sandbox response exceeded its limit",
                    )
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError
        process.wait(timeout=remaining)
    except TimeoutError:
        process.kill()
        process.wait()
        raise DocumentSandboxError("EXTRACTION_TIMEOUT", "Document extraction exceeded its time limit") from None
    except DocumentSandboxError:
        process.kill()
        process.wait()
        raise
    except (OSError, subprocess.TimeoutExpired) as exc:
        process.kill()
        process.wait()
        raise DocumentSandboxError("SANDBOX_UNAVAILABLE", "Document sandbox I/O failed") from exc
    finally:
        selector.close()
        if process.stdin is not None and not process.stdin.closed:
            process.stdin.close()
        if process.stdout is not None:
            process.stdout.close()
    raw_stdout = bytes(stdout)
    try:
        response = json.loads(raw_stdout)
    except (UnicodeDecodeError, json.JSONDecodeError):
        if process.returncode in {-signal.SIGXCPU, -signal.SIGKILL}:
            raise DocumentSandboxError(
                "EXTRACTION_RESOURCE_LIMIT", "Document extraction exceeded a resource limit"
            ) from None
        raise DocumentSandboxError("SANDBOX_RESPONSE_INVALID", "Document sandbox response is invalid") from None
    if not isinstance(response, dict) or response.get("ok") is not True:
        code = response.get("code") if isinstance(response, dict) else None
        safe_code = code if isinstance(code, str) and code.isascii() and code.replace("_", "").isalnum() else None
        if safe_code == "SANDBOX_UNAVAILABLE":
            raise DocumentSandboxError(safe_code, "Required document isolation is unavailable")
        if safe_code in {"INVALID_FILE_LIMIT", "UNSUPPORTED_FORMAT", "UNSAFE_FILE", "FILE_TOO_LARGE",
                         "SIZE_MISMATCH", "HASH_MISMATCH", "FORMAT_MISMATCH", "INVALID_UTF8",
                         "INVALID_TEXT_CONTENT", "PARSER_UNAVAILABLE", "ENCRYPTED_PDF",
                         "PDF_PAGE_LIMIT", "PDF_PARSE_FAILED", "DOCX_ENTRY_LIMIT",
                         "DOCX_EXPANSION_LIMIT", "DOCX_COMPRESSION_RATIO", "INVALID_DOCX",
                         "DOCX_PARSE_FAILED", "SOURCE_UNREADABLE", "SOURCE_CHANGED",
                         "OUTPUT_EXISTS", "EXTRACTION_IO_ERROR", "EXTRACTION_SIZE_LIMIT",
                         "EXTRACTION_RESOURCE_LIMIT"}:
            raise DocumentSandboxError(safe_code, "Document extraction was rejected")
        if process.returncode in {-signal.SIGXCPU, -signal.SIGKILL}:
            raise DocumentSandboxError(
                "EXTRACTION_RESOURCE_LIMIT", "Document extraction exceeded a resource limit"
            )
        raise DocumentSandboxError("EXTRACTION_FAILED", "Document extraction could not finish")
    if process.returncode != 0:
        raise DocumentSandboxError("SANDBOX_RESPONSE_INVALID", "Document sandbox response is invalid")
    report = response.get("report")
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
        request = _request_bytes(
            source, output_jsonl,
            source_fd=descriptor,
            expected_sha256=expected_sha256,
            expected_size_bytes=expected_size_bytes,
            max_file_bytes=max_file_bytes,
        )
        report = _run_worker(
            [], request, timeout=MAX_WALL_SECONDS, pass_fds=(descriptor,),
        )
        _verify_artifact(output_jsonl, report, opened_info)
        if report["source_size_bytes"] != expected_size_bytes:
            raise DocumentSandboxError("SIZE_MISMATCH", "Document size does not match the receipt")
        if report["source_sha256"] != expected_sha256:
            raise DocumentSandboxError("HASH_MISMATCH", "Document hash does not match the receipt")
        report["sandbox"] = {
            "process_isolated": True, "network": "disabled", "filesystem": "landlock",
        }
        return report
    except OSError as exc:
        raise DocumentSandboxError("EXTRACTION_IO_ERROR", "Document extraction could not finish") from exc
    finally:
        os.close(descriptor)


def sandbox_probe() -> dict[str, Any]:
    """Run a harmless child probe used to verify the configured isolation boundary."""
    response = _run_worker(["--sandbox-probe"], b"", timeout=10)
    return response
