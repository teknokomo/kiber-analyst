from __future__ import annotations

import hashlib
import json
import os
import threading
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace

import pytest

from kiber_analyst import document_transfer
from kiber_analyst.document_transfer import upload_path
from kiber_analyst.jobqueue import JobStore, canonical_json
from kiber_analyst.worker import JobWorker


@pytest.fixture
def document_upload(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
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
        "storage_limit_bytes": 8 * 1024 * 1024,
        "min_free_bytes": 0,
    }
    server = document_transfer._Server(
        str(socket_path),
        config,
        lambda project, source_id: project == "project-a" and source_id == "document:guide",
    )
    os.chmod(socket_path, 0o660)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setenv("KIBER_ANALYST_DATA_ROOT", str(data_root))

    payload = b"synthetic document passed through the transfer boundary\n"
    digest = hashlib.sha256(payload).hexdigest()
    try:
        staged = document_transfer.client_upload(
            project="project-a",
            source_id="document:guide",
            title="Guide",
            extension="txt",
            size_bytes=len(payload),
            sha256=digest,
            stream=BytesIO(payload),
            socket_path=str(socket_path),
        )
        yield data_root, staged["upload_id"], payload, digest
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)
        socket_path.unlink(missing_ok=True)


def _worker_and_store(data_root: Path) -> tuple[JobStore, JobWorker]:
    store = JobStore(data_root, require_mount=False)
    store.initialize()
    return store, JobWorker(store=store, pools={})


def _submit_import(worker: JobWorker, upload_id: str, *, dry_run: bool) -> dict:
    argv = [
        "document", "import", "--upload-id", upload_id,
        "--project", "project-a", "--source-id", "document:guide",
    ]
    if dry_run:
        argv.append("--dry-run")
    return worker.submit({"argv": argv}, uid=os.getuid())


@pytest.mark.parametrize("dry_run", [False, True], ids=["import", "dry-run"])
def test_document_import_submission_fingerprint_matches_worker_and_reaches_ingest(
    document_upload, monkeypatch: pytest.MonkeyPatch, dry_run: bool,
) -> None:
    from kiber_analyst import document_import, project_catalog

    data_root, upload_id, payload, digest = document_upload
    store, worker = _worker_and_store(data_root)
    submitted = _submit_import(worker, upload_id, dry_run=dry_run)
    job = store.claim()
    assert job is not None and job.id == submitted["job_id"]

    params = job.command["params"]
    expected_fingerprint = hashlib.sha256(canonical_json(params).encode()).hexdigest()
    item = store.job_items(job.id)[0]
    assert item["key"] == "document-upload"
    assert item["fingerprint"] == expected_fingerprint

    monkeypatch.setattr(
        project_catalog,
        "read_project_access_policy",
        lambda _path: SimpleNamespace(control_principal="installation-operator"),
    )
    calls: list[dict] = []

    def fake_ingest(path: Path, **kwargs):
        assert path == upload_path(
            document_transfer.inspect_upload(upload_id, data_root=data_root),
            data_root=data_root,
        )
        assert path.read_bytes() == payload
        calls.append({"path": path, **kwargs})
        return {
            "status": "dry_run" if kwargs["dry_run"] else "complete",
            "extraction_status": "complete",
            "segments": 1,
            "empty_segments": 0,
            "original_sha256": digest,
            "original_size_bytes": len(payload),
            "rollback_confirmed": kwargs["dry_run"],
        }

    monkeypatch.setattr(document_import, "ingest_document", fake_ingest)
    worker.process(job)

    assert len(calls) == 1
    assert calls[0]["dry_run"] is dry_run
    assert store.status(job.id)["state"] == "done"
    assert store.result(job.id)["original_sha256"] == digest


@pytest.mark.parametrize(
    ("tamper", "expected_code"),
    [
        ("bytes", "DOCUMENT_UPLOAD_HASH_MISMATCH"),
        ("metadata", "SOURCE_CHANGED"),
    ],
)
def test_document_import_rejects_staged_content_or_metadata_change(
    document_upload, monkeypatch: pytest.MonkeyPatch, tamper: str, expected_code: str,
) -> None:
    from kiber_analyst import document_import, project_catalog

    data_root, upload_id, _payload, _digest = document_upload
    store, worker = _worker_and_store(data_root)
    submitted = _submit_import(worker, upload_id, dry_run=False)

    if tamper == "bytes":
        manifest = document_transfer.inspect_upload(upload_id, data_root=data_root)
        upload_path(manifest, data_root=data_root).write_bytes(b"tampered staged bytes\n")
    else:
        manifest_path = data_root / "document-uploads" / f"{upload_id}.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["title"] = "Changed after submission"
        manifest_path.write_text(json.dumps(manifest) + "\n", encoding="utf-8")
        manifest_path.chmod(0o600)

    monkeypatch.setattr(
        project_catalog,
        "read_project_access_policy",
        lambda _path: SimpleNamespace(control_principal="installation-operator"),
    )
    calls: list[dict] = []
    monkeypatch.setattr(
        document_import, "ingest_document",
        lambda *_args, **kwargs: calls.append(kwargs),
    )

    job = store.claim()
    assert job is not None and job.id == submitted["job_id"]
    worker.process(job)

    assert calls == []
    assert store.status(job.id)["state"] == "failed"
    assert store.result(job.id)["error"]["code"] == expected_code
