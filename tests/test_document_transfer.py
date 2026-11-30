from __future__ import annotations

import hashlib
import os
import socket
import threading
import time
from io import BytesIO
from pathlib import Path

import pytest

from kiber_analyst import document_transfer as transfer


@pytest.fixture
def transfer_server(tmp_path: Path):
    data_root = tmp_path / "data"
    data_root.mkdir(mode=0o700)
    runtime = tmp_path / "runtime"
    runtime.mkdir(mode=0o700)
    socket_path = runtime / "document.sock"
    config = {
        "version": 1,
        "socket_path": str(socket_path),
        "data_root": str(data_root),
        "broker_socket": str(runtime / "broker.sock"),
        "allowed_uids": [os.getuid()],
        "socket_gid": os.getgid(),
        "storage_limit_bytes": 16 * 1024 * 1024,
        "min_free_bytes": 0,
    }
    server = transfer._Server(
        str(socket_path), config,
        lambda project, source_id: project == "project-a" and source_id == "document:guide",
    )
    os.chmod(socket_path, 0o660)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield config
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)
        socket_path.unlink(missing_ok=True)


def upload(config: dict, payload: bytes, *, title="Guide"):
    return transfer.client_upload(
        project="project-a", source_id="document:guide", title=title,
        extension="txt", size_bytes=len(payload),
        sha256=hashlib.sha256(payload).hexdigest(), stream=BytesIO(payload),
        socket_path=config["socket_path"],
    )


def test_document_transfer_streams_verifies_and_reuses_complete_upload(transfer_server):
    config = transfer_server
    payload = (b"synthetic document text\n" * 80_000)
    result = upload(config, payload)
    assert result["status"] == "staged"
    upload_id = result["upload_id"]
    manifest = transfer.inspect_upload(upload_id, data_root=Path(config["data_root"]))
    assert manifest["size_bytes"] == len(payload)
    assert manifest["sha256"] == hashlib.sha256(payload).hexdigest()
    assert transfer.upload_path(manifest, data_root=Path(config["data_root"])).read_bytes() == payload

    repeated = upload(config, payload)
    assert repeated["upload_id"] == upload_id
    assert repeated["reused"] is True


def test_document_transfer_rejects_unauthorized_scope_before_staging(transfer_server):
    config = transfer_server
    with pytest.raises(transfer.DocumentTransferError, match="PROJECT_NOT_ALLOWED"):
        transfer.client_upload(
            project="project-b", source_id="document:guide", title="Guide",
            extension="txt", size_bytes=3,
            sha256=hashlib.sha256(b"abc").hexdigest(), stream=BytesIO(b"abc"),
            socket_path=config["socket_path"],
        )
    uploads = Path(config["data_root"]) / "document-uploads"
    assert not uploads.exists() or list(uploads.iterdir()) == []


def test_document_transfer_rejects_bad_hash_and_incomplete_stream(transfer_server):
    config = transfer_server
    with pytest.raises(transfer.DocumentTransferError, match="DOCUMENT_UPLOAD_HASH_MISMATCH"):
        transfer.client_upload(
            project="project-a", source_id="document:guide", title="Bad hash",
            extension="txt", size_bytes=3, sha256="0" * 64,
            stream=BytesIO(b"abc"), socket_path=config["socket_path"],
        )
    with pytest.raises(transfer.DocumentTransferError, match="DOCUMENT_UPLOAD_INTERRUPTED"):
        transfer.client_upload(
            project="project-a", source_id="document:guide", title="Short body",
            extension="txt", size_bytes=4,
            sha256=hashlib.sha256(b"abcd").hexdigest(), stream=BytesIO(b"abc"),
            socket_path=config["socket_path"],
        )
    assert list((Path(config["data_root"]) / "document-uploads").glob("*.json")) == []


def test_document_transfer_quota_failure_does_not_create_staged_files(transfer_server):
    config = transfer_server
    config["storage_limit_bytes"] = 2
    with pytest.raises(transfer.DocumentTransferError, match="DOCUMENT_STORAGE_QUOTA_EXCEEDED"):
        upload(config, b"larger than quota")
    assert list((Path(config["data_root"]) / "document-uploads").iterdir()) == []


def test_document_transfer_cleanup_requires_and_removes_verified_upload(transfer_server):
    config = transfer_server
    result = upload(config, b"immutable fixture")
    transfer.cleanup_upload(result["upload_id"], data_root=Path(config["data_root"]))
    with pytest.raises(transfer.DocumentTransferError, match="DOCUMENT_UPLOAD_NOT_FOUND"):
        transfer.inspect_upload(result["upload_id"], data_root=Path(config["data_root"]))


def test_document_transfer_rejects_tampered_staged_bytes(transfer_server):
    config = transfer_server
    result = upload(config, b"original")
    manifest = transfer.inspect_upload(result["upload_id"], data_root=Path(config["data_root"]))
    transfer.upload_path(manifest, data_root=Path(config["data_root"])).write_bytes(b"replaced")
    with pytest.raises(transfer.DocumentTransferError, match="DOCUMENT_UPLOAD_HASH_MISMATCH"):
        transfer.inspect_upload(result["upload_id"], data_root=Path(config["data_root"]))


def test_document_transfer_concurrent_identical_uploads_reuse_one_revision(
    transfer_server, monkeypatch: pytest.MonkeyPatch,
):
    config = transfer_server
    payload = b"same upload from two independent clients" * 1000
    original = transfer._find_reusable
    first_checks = threading.Barrier(2)
    counter_lock = threading.Lock()
    checks = 0

    def synchronized_find(cfg, header):
        nonlocal checks
        result = original(cfg, header)
        with counter_lock:
            checks += 1
            first = checks <= 2
        if first:
            first_checks.wait(timeout=3)
        return result

    monkeypatch.setattr(transfer, "_find_reusable", synchronized_find)
    results: list[dict] = []
    failures: list[BaseException] = []

    def run_upload():
        try:
            results.append(upload(config, payload))
        except BaseException as exc:  # pragma: no cover - asserted below
            failures.append(exc)

    threads = [threading.Thread(target=run_upload) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5)
    assert all(not thread.is_alive() for thread in threads)
    assert failures == []
    assert len(results) == 2
    assert results[0]["upload_id"] == results[1]["upload_id"]
    assert sorted(result["reused"] for result in results) == [False, True]
    root = Path(config["data_root"]) / "document-uploads"
    assert len(list(root.glob("*.json"))) == 1
    assert len(list(root.glob("*.txt"))) == 1


def test_document_transfer_rejects_symlinked_storage_ancestor(tmp_path: Path):
    actual = tmp_path / "actual"
    actual.mkdir(mode=0o700)
    link = tmp_path / "linked"
    link.symlink_to(actual, target_is_directory=True)
    with pytest.raises(transfer.DocumentTransferError, match="DOCUMENT_STORAGE_UNSAFE"):
        transfer._upload_root(link)


def test_document_transfer_idle_client_times_out_and_releases_reservation(transfer_server):
    config = transfer_server
    old_timeout = transfer.IDLE_TIMEOUT_SECONDS
    transfer.IDLE_TIMEOUT_SECONDS = 0.1
    try:
        # The fixture owns the server thread; use a raw peer that stops after
        # the validated header to exercise the bounded receive path.
        peer = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        peer.connect(config["socket_path"])
        header = {
            "version": 1, "project": "project-a", "source_id": "document:guide",
            "title": "Hang", "extension": "txt", "size_bytes": 4,
            "sha256": hashlib.sha256(b"data").hexdigest(),
        }
        import json
        import struct

        encoded = json.dumps(header, separators=(",", ":"), sort_keys=True).encode()
        peer.sendall(struct.pack("!I", len(encoded)) + encoded)
        with peer.makefile("rb") as stream:
            response = stream.readline()
        assert b'"status":"ready"' in response
        time.sleep(0.25)
        peer.close()
        root = Path(config["data_root"]) / "document-uploads"
        for _ in range(50):
            if not list(root.iterdir()):
                break
            time.sleep(0.01)
        assert list(root.iterdir()) == []
    finally:
        transfer.IDLE_TIMEOUT_SECONDS = old_timeout
