"""Bounded stdin bridge for the cross-UID Telegram forced-command route."""

from __future__ import annotations

import json
import os
import re
import select
import shlex
import sys
import time
from typing import BinaryIO

from kiber_analyst.telegram_control import _parse, execute

_MAX_REQUEST_BYTES = 1024
_READ_TIMEOUT_SECONDS = 10.0
_PROJECT_RE = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}\Z")
_OPERATIONS = {"export", "resume", "services", "status", "budget", "transfer", "transfer-status"}


def _read_command(stream: BinaryIO, *, timeout_seconds: float = _READ_TIMEOUT_SECONDS) -> str:
    """Read one JSON argument vector and validate it with the public parser."""
    try:
        descriptor = stream.fileno()
    except (AttributeError, OSError, ValueError):
        raw = stream.readline(_MAX_REQUEST_BYTES + 1)
        if len(raw) > _MAX_REQUEST_BYTES or not raw.endswith(b"\n") or stream.read(1):
            raise ValueError("INVALID_REQUEST")
    else:
        deadline = time.monotonic() + timeout_seconds
        request = bytearray()
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ValueError("INVALID_REQUEST")
            try:
                readable, _, _ = select.select([descriptor], [], [], remaining)
            except (OSError, ValueError):
                raise ValueError("INVALID_REQUEST") from None
            if not readable:
                raise ValueError("INVALID_REQUEST")
            try:
                chunk = os.read(descriptor, _MAX_REQUEST_BYTES + 1 - len(request))
            except OSError:
                raise ValueError("INVALID_REQUEST") from None
            if not chunk:
                break
            request.extend(chunk)
            if len(request) > _MAX_REQUEST_BYTES:
                raise ValueError("INVALID_REQUEST")
            newline = request.find(b"\n")
            if newline >= 0:
                if newline != len(request) - 1:
                    raise ValueError("INVALID_REQUEST")
                break
        raw = bytes(request)
        if not raw.endswith(b"\n"):
            raise ValueError("INVALID_REQUEST")
    try:
        words = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError):
        raise ValueError("INVALID_REQUEST") from None
    if (
        not isinstance(words, list)
        or not 2 <= len(words) <= 3
        or any(
            not isinstance(word, str)
            or not word
            or len(word) > 180
            or any(ord(char) < 32 or ord(char) == 127 for char in word)
            for word in words
        )
        or words[0] not in _OPERATIONS
    ):
        raise ValueError("INVALID_REQUEST")

    operation = words[0]
    if operation in {"transfer", "transfer-status"}:
        if len(words) != 3 or _PROJECT_RE.fullmatch(words[2]) is None:
            raise ValueError("INVALID_REQUEST")
    elif operation in {"services", "status", "budget"} and len(words) != 2:
        raise ValueError("INVALID_REQUEST")
    elif operation in {"export", "resume"} and len(words) not in {2, 3}:
        raise ValueError("INVALID_REQUEST")

    command = shlex.join(words)
    try:
        _parse(command)
    except ValueError as exc:
        raise ValueError(str(exc)) from None
    return command


def main() -> int:
    """Run one fixed Telegram operation without accepting a shell command."""
    try:
        command = _read_command(sys.stdin.buffer)
    except ValueError as exc:
        code = str(exc)
        if not re.fullmatch(r"[A-Z][A-Z0-9_]{1,80}", code):
            code = "INVALID_REQUEST"
        response = {
            "ok": False,
            "error_code": code,
            "message": "Telegram control request was rejected safely.",
        }
    else:
        response = execute(command)
    sys.stdout.write(json.dumps(response, ensure_ascii=False, sort_keys=True) + "\n")
    return 0 if response.get("ok") is True else 1


if __name__ == "__main__":
    raise SystemExit(main())
