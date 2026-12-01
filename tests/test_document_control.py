from __future__ import annotations

import hashlib
import io
import os
from pathlib import Path

import pytest

from kiber_analyst import document_control, document_transfer


@pytest.fixture
def document_transfer_server(tmp_path: Path):
    data = tmp_path / "data"
    data.mkdir(mode=0o700)
    runtime = tmp_path / "runtime"
    runtime.mkdir(mode=0o700)
    socket_path = runtime / "document.sock"
    config = {
        "version": 1,
        "socket_path": str(socket_path),
        "data_root": str(data),
        "broker_socket": str(runtime / "broker.sock"),
        "allowed_uids": [os.getuid()],
        "socket_gid": os.getgid(),
        "storage_limit_bytes": 8 * 1024 * 1024,
        "min_free_bytes": 0,
    }
    server = document_transfer._Server(
        str(socket_path), config,
        lambda project, source_id: project == "project-a" and source_id == "document:guide",
    )
    os.chmod(socket_path, 0o660)
    import threading

    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield socket_path, data
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)
        socket_path.unlink(missing_ok=True)


def test_document_control_streams_through_the_restricted_entrypoint(document_transfer_server):
    socket_path, _data = document_transfer_server
    body = b"document upload through the fixed command"
    digest = hashlib.sha256(body).hexdigest()
    response = document_control.execute(
        f"upload project-a document:guide 'A small guide' txt {len(body)} {digest}",
        stream=io.BytesIO(body),
        socket_path=str(socket_path),
    )
    assert response == {
        "ok": True,
        "result": {
            "status": "staged", "upload_id": response["result"]["upload_id"],
            "size_bytes": len(body), "sha256": digest, "reused": False,
        },
    }


@pytest.mark.parametrize(
    ("command", "code"),
    [
        ("run /bin/sh", "INVALID_REQUEST"),
        ("upload project-a github:owner/repo Guide txt 10 " + "a" * 64,
         "INVALID_SOURCE_ID"),
        ("upload project-b document:guide Guide txt 10 " + "a" * 64,
         "PROJECT_NOT_ALLOWED"),
    ],
)
def test_document_control_rejects_invalid_commands_without_payload_echo(
    document_transfer_server, command: str, code: str,
):
    socket_path, _data = document_transfer_server
    response = document_control.execute(
        command, stream=io.BytesIO(b"private synthetic payload"), socket_path=str(socket_path),
    )
    assert response == {"ok": False, "error_code": code}
    assert "private synthetic payload" not in repr(response)
