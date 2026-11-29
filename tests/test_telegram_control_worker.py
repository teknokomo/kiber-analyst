from __future__ import annotations

import io
import json
from types import SimpleNamespace

import pytest

from kiber_analyst import telegram_control_worker

SOURCE = "telegram:-10012345:topic:2049"


@pytest.mark.parametrize(
    "words",
    [
        ["status", SOURCE],
        ["budget", SOURCE],
        ["transfer-status", SOURCE, "razrabotka-nastolok"],
        ["export", SOURCE, "4000MB"],
        ["resume", SOURCE, "100MiB"],
        ["services", SOURCE],
    ],
)
def test_worker_bridge_accepts_fixed_telegram_argument_vectors(words):
    raw = json.dumps(words).encode() + b"\n"
    command = telegram_control_worker._read_command(io.BytesIO(raw))

    assert command.startswith(words[0])
    assert telegram_control_worker._read_command(io.BytesIO(raw)) == command


@pytest.mark.parametrize(
    "words",
    [
        ["status", SOURCE, "unexpected"],
        ["transfer-status", SOURCE],
        ["transfer-status", SOURCE, "Bad/slug"],
        ["export", SOURCE, "4000000001B"],
        ["status", "../../etc/passwd"],
        ["status", SOURCE + "; id"],
    ],
)
def test_worker_bridge_rejects_invalid_or_shell_like_vectors(words):
    raw = json.dumps(words).encode() + b"\n"

    with pytest.raises(ValueError):
        telegram_control_worker._read_command(io.BytesIO(raw))


def test_worker_bridge_bounds_input_and_rejects_extra_lines():
    with pytest.raises(ValueError, match="INVALID_REQUEST"):
        telegram_control_worker._read_command(io.BytesIO(b"[\"status\",\"x\"]" + b" " * 1024))
    with pytest.raises(ValueError, match="INVALID_REQUEST"):
        telegram_control_worker._read_command(
            io.BytesIO(json.dumps(["status", SOURCE]).encode() + b"\n[]\n")
        )


def test_worker_bridge_main_returns_safe_json_without_shell(monkeypatch):
    words = ["transfer-status", SOURCE, "razrabotka-nastolok"]
    monkeypatch.setattr(
        telegram_control_worker.sys,
        "stdin",
        SimpleNamespace(buffer=io.BytesIO(json.dumps(words).encode() + b"\n")),
    )
    monkeypatch.setattr(
        telegram_control_worker.sys, "stdout", io.StringIO(),
    )
    calls = []
    monkeypatch.setattr(
        telegram_control_worker, "execute",
        lambda command: calls.append(command) or {
            "ok": True,
            "result": {"source_id": SOURCE, "status": "not_staged"},
        },
    )

    assert telegram_control_worker.main() == 0
    output = telegram_control_worker.sys.stdout.getvalue()
    assert json.loads(output) == {
        "ok": True,
        "result": {"source_id": SOURCE, "status": "not_staged"},
    }
    assert len(calls) == 1
    assert ";" not in calls[0]
