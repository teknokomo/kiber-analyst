from __future__ import annotations

import io
import json
import os
import threading
import time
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


def test_worker_bridge_returns_after_complete_line_without_waiting_for_eof():
    read_fd, write_fd = os.pipe()
    stream = os.fdopen(read_fd, "rb", buffering=0)
    payload = json.dumps(["status", SOURCE]).encode() + b"\n"
    result = []
    failure = []
    completed = threading.Event()

    def read_request():
        try:
            result.append(telegram_control_worker._read_command(stream, timeout_seconds=1.0))
        except Exception as exc:  # pragma: no cover - diagnostic captured for assertion below
            failure.append(exc)
        finally:
            completed.set()

    try:
        os.write(write_fd, payload)
        started = time.monotonic()
        reader = threading.Thread(target=read_request, daemon=True)
        reader.start()
        assert completed.wait(0.5), "bridge waited for EOF after receiving a complete request"
        assert time.monotonic() - started < 0.5
        assert not failure
        assert result == [f"status {SOURCE}"]
    finally:
        os.close(write_fd)
        stream.close()
        if "reader" in locals():
            reader.join(timeout=1)


def test_worker_bridge_rejects_incomplete_line_after_bounded_wait():
    read_fd, write_fd = os.pipe()
    stream = os.fdopen(read_fd, "rb", buffering=0)
    try:
        os.write(write_fd, b'["status",')
        started = time.monotonic()
        with pytest.raises(ValueError, match="INVALID_REQUEST"):
            telegram_control_worker._read_command(stream, timeout_seconds=0.05)
        assert time.monotonic() - started < 0.5
    finally:
        os.close(write_fd)
        stream.close()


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


def test_worker_bridge_main_executes_only_first_separately_delivered_pipe_line(monkeypatch):
    read_fd, write_fd = os.pipe()
    stream = os.fdopen(read_fd, "rb", buffering=0)
    output = io.StringIO()
    first = json.dumps(["status", SOURCE]).encode() + b"\n"
    second = json.dumps(["budget", SOURCE]).encode() + b"\n"
    calls = []
    result = []
    failure = []
    completed = threading.Event()
    monkeypatch.setattr(telegram_control_worker.sys, "stdin", SimpleNamespace(buffer=stream))
    monkeypatch.setattr(telegram_control_worker.sys, "stdout", output)
    monkeypatch.setattr(
        telegram_control_worker,
        "execute",
        lambda command: calls.append(command) or {"ok": True, "result": {"status": "ok"}},
    )

    def run_main():
        try:
            result.append(telegram_control_worker.main())
        except BaseException as exc:  # pragma: no cover - surfaced by the assertion below
            failure.append(exc)
        finally:
            completed.set()

    thread = threading.Thread(target=run_main, daemon=True)
    try:
        thread.start()
        os.write(write_fd, first)
        assert completed.wait(1.0), "helper did not return after its first complete line"
        os.write(write_fd, second)

        # The second line arrived only after main returned. It remains unread and
        # cannot be dispatched as a second request by this one-shot process.
        assert stream.read(len(second)) == second
        assert not failure
        assert result == [0]
        assert calls == [f"status {SOURCE}"]
        assert json.loads(output.getvalue()) == {"ok": True, "result": {"status": "ok"}}
    finally:
        os.close(write_fd)
        stream.close()
        thread.join(timeout=1)
