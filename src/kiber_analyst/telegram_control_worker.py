"""Bounded stdin bridge for the cross-UID Telegram forced-command route."""

from __future__ import annotations

import json
import re
import shlex
import sys
from typing import BinaryIO

from kiber_analyst.telegram_control import _parse, execute

_MAX_REQUEST_BYTES = 1024
_PROJECT_RE = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}\Z")
_OPERATIONS = {"export", "resume", "services", "status", "budget", "transfer", "transfer-status"}


def _read_command(stream: BinaryIO) -> str:
    """Read one JSON argument vector and validate it with the public parser."""
    raw = stream.readline(_MAX_REQUEST_BYTES + 1)
    if len(raw) > _MAX_REQUEST_BYTES or not raw.endswith(b"\n") or stream.read(1):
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
