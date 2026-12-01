"""Fixed SSH endpoint for streaming one document into the transfer service."""

from __future__ import annotations

import json
import os
import pwd
import re
import shlex
import stat
import sys
from pathlib import Path, PurePosixPath
from typing import Any, BinaryIO

from kiber_analyst.config_paths import config_path
from kiber_analyst.document_transfer import (
    MAX_DOCUMENT_BYTES,
    DocumentTransferError,
    _verify_directory_chain,
    client_upload,
)

_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_PROJECT = re.compile(r"[a-z0-9][a-z0-9-]{0,62}\Z")
_SOURCE = re.compile(r"document:[a-z0-9][a-z0-9._-]{0,62}\Z")
_TITLE = re.compile(r"[^\x00-\x1f\x7f]{1,180}\Z")
_EXTENSION = re.compile(r"(?:txt|md|markdown|pdf|docx)\Z")


def _words(value: str | list[str] | tuple[str, ...]) -> list[str]:
    if isinstance(value, str):
        if len(value.encode("utf-8")) > 1024 or any(c in value for c in "\x00\r\n"):
            raise ValueError("INVALID_REQUEST")
        try:
            words = shlex.split(value, posix=True)
        except ValueError:
            raise ValueError("INVALID_REQUEST") from None
    elif isinstance(value, (list, tuple)):
        words = list(value)
    else:
        raise ValueError("INVALID_REQUEST")
    if (len(words) != 7 or words[0] != "upload"
            or any(not isinstance(word, str) or len(word) > 180 for word in words)):
        raise ValueError("INVALID_REQUEST")
    _, project, source_id, title, extension, size, digest = words
    if _PROJECT.fullmatch(project) is None:
        raise ValueError("INVALID_PROJECT")
    if _SOURCE.fullmatch(source_id) is None:
        raise ValueError("INVALID_SOURCE_ID")
    if _TITLE.fullmatch(title) is None:
        raise ValueError("INVALID_TITLE")
    if _EXTENSION.fullmatch(extension) is None:
        raise ValueError("UNSUPPORTED_DOCUMENT_FORMAT")
    if not re.fullmatch(r"(?:0|[1-9][0-9]{0,9})", size) or int(size) > MAX_DOCUMENT_BYTES:
        raise ValueError("DOCUMENT_UPLOAD_TOO_LARGE")
    if _SHA256.fullmatch(digest) is None:
        raise ValueError("INVALID_SHA256")
    return words


def _load_client_socket(path: Path | None = None) -> str:
    """Read only the non-secret socket setting from the export account config."""
    candidate = path or config_path("document-transfer-client.json")
    try:
        _verify_directory_chain(candidate.parent, final_owner=os.geteuid())
        info = candidate.lstat()
        if (not candidate.is_absolute() or not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.geteuid() or info.st_nlink != 1
                or stat.S_IMODE(info.st_mode) != 0o600 or info.st_size > 4096):
            raise ValueError("DOCUMENT_TRANSFER_CONFIG_INVALID")
        fd = os.open(candidate, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
        try:
            opened = os.fstat(fd)
            if ((opened.st_dev, opened.st_ino, opened.st_size, opened.st_mtime_ns,
                 opened.st_ctime_ns, opened.st_nlink)
                    != (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns,
                        info.st_ctime_ns, info.st_nlink)
                    or not stat.S_ISREG(opened.st_mode) or opened.st_uid != os.geteuid()
                    or stat.S_IMODE(opened.st_mode) != 0o600):
                raise ValueError("DOCUMENT_TRANSFER_CONFIG_INVALID")
            raw = bytearray()
            while len(raw) <= 4096:
                chunk = os.read(fd, 4097 - len(raw))
                if not chunk:
                    break
                raw.extend(chunk)
        finally:
            os.close(fd)
        if len(raw) > 4096:
            raise ValueError("DOCUMENT_TRANSFER_CONFIG_INVALID")
        payload = json.loads(raw)
    except ValueError:
        raise
    except (OSError, UnicodeError, json.JSONDecodeError):
        raise ValueError("DOCUMENT_TRANSFER_CONFIG_INVALID") from None
    if not isinstance(payload, dict) or set(payload) != {"version", "socket_path"}:
        raise ValueError("DOCUMENT_TRANSFER_CONFIG_INVALID")
    socket_path = payload.get("socket_path")
    if (payload.get("version") != 1 or not isinstance(socket_path, str)
            or not socket_path.startswith("/")
            or ".." in PurePosixPath(socket_path).parts or "\x00" in socket_path):
        raise ValueError("DOCUMENT_TRANSFER_CONFIG_INVALID")
    return socket_path


def execute(
    command: str | list[str] | tuple[str, ...],
    *,
    stream: BinaryIO,
    socket_path: str | None = None,
) -> dict[str, Any]:
    """Run the one permitted upload operation and return a redacted response."""
    try:
        words = _words(command)
        _, project, source_id, title, extension, size, digest = words
        result = client_upload(
            project=project,
            source_id=source_id,
            title=title,
            extension=extension,
            size_bytes=int(size),
            sha256=digest,
            stream=stream,
            socket_path=socket_path or _load_client_socket(),
        )
        return {
            "ok": True,
            "result": {
                "status": result["status"],
                "upload_id": result["upload_id"],
                "size_bytes": result.get("size_bytes", int(size)),
                "sha256": result.get("sha256", digest),
                "reused": result.get("reused", False),
            },
        }
    except DocumentTransferError as exc:
        code = exc.code if re.fullmatch(r"[A-Z][A-Z0-9_]{1,79}", exc.code) else "DOCUMENT_TRANSFER_FAILED"
        return {"ok": False, "error_code": code}
    except ValueError as exc:
        code = str(exc)
        if not re.fullmatch(r"[A-Z][A-Z0-9_]{1,79}", code):
            code = "DOCUMENT_TRANSFER_CONFIG_INVALID"
        return {"ok": False, "error_code": code}
    except Exception:  # noqa: BLE001 - the forced-command boundary never exposes details.
        return {"ok": False, "error_code": "DOCUMENT_TRANSFER_FAILED"}


def main() -> int:
    try:
        home = Path(pwd.getpwuid(os.getuid()).pw_dir)
    except (KeyError, OSError):
        sys.stdout.write('{"ok":false,"error_code":"CONTROL_USER_INVALID"}\n')
        return 1
    command = os.environ.get("SSH_ORIGINAL_COMMAND")
    os.environ.clear()
    os.environ.update({"HOME": str(home), "PATH": "/usr/bin:/bin", "LANG": "C.UTF-8"})
    if command is None:
        command = sys.argv[1:]
    result = execute(command, stream=sys.stdin.buffer)
    sys.stdout.write(json.dumps(result, ensure_ascii=False, sort_keys=True) + "\n")
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
