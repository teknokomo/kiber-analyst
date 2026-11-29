from __future__ import annotations

import hashlib
import json
import sqlite3
import subprocess
from datetime import datetime, timezone
from pathlib import Path

import pytest

from kiber_analyst.backup import (
    BackupError,
    RcloneDestination,
    _validate_backup_pair,
    _validate_remote_root,
    main,
    publish_backups,
    snapshot_broker_database,
)


class RecordingDestination:
    name = "test"

    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}

    def publish_and_verify(self, source: Path) -> None:
        self.files = {
            path.relative_to(source).as_posix(): path.read_bytes()
            for path in source.rglob("*")
            if path.is_file()
        }


def _write(path: Path, value: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(value)


def _queue_database(path: Path, job_ids: tuple[str, ...]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE jobs (id TEXT PRIMARY KEY, idempotency_key TEXT)")
        db.executemany("INSERT INTO jobs VALUES (?, ?)", [(job, None) for job in job_ids])


def _broker_database(path: Path, job_links: tuple[tuple[str, str], ...]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE requests (id TEXT PRIMARY KEY)")
        db.execute(
            "CREATE TABLE attempts (request_id TEXT REFERENCES requests(id), "
            "attempt INTEGER, job_id TEXT NOT NULL UNIQUE, "
            "PRIMARY KEY(request_id, attempt))"
        )
        for request_id, job_id in job_links:
            db.execute("INSERT INTO requests VALUES (?)", (request_id,))
            db.execute("INSERT INTO attempts VALUES (?, 1, ?)", (request_id, job_id))


def _paired_snapshots(root: Path, *, job_ids=("job-1",), links=(("req-1", "job-1"),)) -> tuple[Path, Path]:
    queue = root / "daily-test.sqlite3"
    broker = root / "broker" / "daily-test-requests.sqlite3"
    _queue_database(queue, job_ids)
    _broker_database(broker, links)
    return queue, broker


def test_publish_requires_both_queue_and_knowledge(tmp_path: Path) -> None:
    root = tmp_path / "backups"
    root.mkdir()
    (root / "knowledge").mkdir()
    (root / "broker").mkdir()
    queue, broker = _paired_snapshots(root)
    destination = RecordingDestination()

    with pytest.raises(BackupError, match="Knowledge dump is missing"):
        publish_backups(root, destination, queue_snapshot=queue, broker_snapshot=broker)

    assert destination.files == {}


def test_publish_writes_checksums_and_one_verified_manifest_tree(tmp_path: Path) -> None:
    root = tmp_path / "backups"
    queue, broker = _paired_snapshots(root)
    _write(root / "knowledge" / "knowledge-test.dump", b"knowledge snapshot")
    destination = RecordingDestination()

    report = publish_backups(
        root,
        destination,
        queue_snapshot=queue,
        broker_snapshot=broker,
        now=datetime(2026, 11, 7, 12, 34, 56, tzinfo=timezone.utc),
    )

    assert report == {
        "manifest": "manifest-20261107T123456.000000Z.json",
        "queue_files": 1,
        "broker_files": 1,
        "knowledge_files": 1,
        "verified": True,
    }
    assert destination.files["queue/daily-test.sqlite3"] == queue.read_bytes()
    assert destination.files["broker/daily-test-requests.sqlite3"] == broker.read_bytes()
    assert destination.files["knowledge/knowledge-test.dump"] == b"knowledge snapshot"
    assert "queue/SHA256SUMS" in destination.files
    assert "broker/SHA256SUMS" in destination.files
    assert "knowledge/SHA256SUMS" in destination.files
    manifest = json.loads(destination.files[f"manifests/{report['manifest']}"])
    assert manifest["destination_backend"] == "test"
    objects = {entry["remote_path"]: entry for entry in manifest["files"]}
    assert objects["queue/daily-test.sqlite3"]["sha256"] == hashlib.sha256(queue.read_bytes()).hexdigest()
    assert objects["broker/daily-test-requests.sqlite3"]["sha256"] == hashlib.sha256(
        broker.read_bytes()
    ).hexdigest()
    assert objects["knowledge/knowledge-test.dump"]["size_bytes"] == len(
        b"knowledge snapshot"
    )

    for checksum_path, file_path in (
        (root / "SHA256SUMS", queue),
        (root / "broker" / "SHA256SUMS", broker),
        (root / "knowledge" / "SHA256SUMS", root / "knowledge" / "knowledge-test.dump"),
    ):
        expected, name = checksum_path.read_text(encoding="utf-8").strip().split("  ", 1)
        assert name == file_path.name
        assert expected == hashlib.sha256(file_path.read_bytes()).hexdigest()


def test_backup_pair_rejects_broker_reference_missing_from_queue(tmp_path: Path) -> None:
    root = tmp_path / "backups"
    queue, broker = _paired_snapshots(root, job_ids=("job-present",), links=(("req", "job-missing"),))
    _write(root / "knowledge" / "knowledge-test.dump", b"knowledge")
    destination = RecordingDestination()

    with pytest.raises(BackupError, match="references jobs missing"):
        publish_backups(root, destination, queue_snapshot=queue, broker_snapshot=broker)

    assert destination.files == {}


def test_broker_snapshot_rejects_dangling_link_without_leaving_a_candidate(tmp_path: Path) -> None:
    root = tmp_path / "backups"
    queue = root / "daily-test.sqlite3"
    source = tmp_path / "live-requests.sqlite3"
    _queue_database(queue, ("job-present",))
    _broker_database(source, (("req-1", "job-missing"),))

    with pytest.raises(BackupError, match="references jobs missing"):
        snapshot_broker_database(source, root, queue)

    assert list((root / "broker").iterdir()) == []


def test_broker_snapshot_restores_and_preserves_request_job_links(tmp_path: Path) -> None:
    root = tmp_path / "backups"
    queue = root / "daily-test.sqlite3"
    source = tmp_path / "live-requests.sqlite3"
    _queue_database(queue, ("job-1", "job-2"))
    _broker_database(source, (("req-1", "job-1"), ("req-2", "job-2")))

    snapshot = snapshot_broker_database(source, root, queue)
    assert snapshot.exists()
    assert snapshot.stat().st_mode & 0o777 == 0o600
    assert _validate_backup_pair(queue, snapshot) == {"queue_jobs": 2, "broker_job_links": 2}

    restored = tmp_path / "scratch-restored.sqlite3"
    with sqlite3.connect(f"file:{snapshot}?mode=ro", uri=True) as source_db, sqlite3.connect(restored) as target_db:
        source_db.backup(target_db)
    assert _validate_backup_pair(queue, restored) == {"queue_jobs": 2, "broker_job_links": 2}


def test_backup_verify_pair_cli_is_read_only_and_returns_safe_summary(tmp_path: Path, capsys) -> None:
    root = tmp_path / "backups"
    queue, broker = _paired_snapshots(root)

    assert main(["--verify-pair", str(queue), str(broker)]) == 0
    assert json.loads(capsys.readouterr().out) == {
        "status": "verified",
        "queue_jobs": 1,
        "broker_job_links": 1,
    }


@pytest.mark.parametrize(
    "value",
    [
        "",
        "archive:",
        "archive:/absolute",
        "archive:backup/../escape",
        "s3:bucket\n--config=/tmp/secret",
    ],
)
def test_remote_root_rejects_unsafe_or_incomplete_values(value: str) -> None:
    with pytest.raises(BackupError):
        _validate_remote_root(value)


def test_rclone_transport_supports_configured_remote_name_without_echoing_failure(
    tmp_path: Path, monkeypatch
) -> None:
    calls: list[list[str]] = []

    def fake_run(args, **_kwargs):
        calls.append(args)
        return subprocess.CompletedProcess(args, 7, stdout="", stderr="socks5://user:secret@proxy")

    monkeypatch.setattr("kiber_analyst.backup.subprocess.run", fake_run)
    destination = RcloneDestination(
        "s3:bucket/kiber-analyst",
        config=tmp_path / "rclone.conf",
        binary="rclone-test-double",
    )

    with pytest.raises(BackupError) as error:
        destination.publish_and_verify(tmp_path)

    assert "secret" not in str(error.value)
    assert len(calls) == 1
    assert calls[0][0:4] == [
        "rclone-test-double",
        "copy",
        str(tmp_path),
        "s3:bucket/kiber-analyst",
    ]
