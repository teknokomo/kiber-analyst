from __future__ import annotations

import hashlib
import json
import sqlite3
import subprocess
from datetime import datetime, timezone
from pathlib import Path

import pytest

from kiber_analyst.backup import (
    RECOVERY_PAIRS_TO_KEEP,
    BackupError,
    RcloneDestination,
    _archive_pair,
    _archive_pair_metadata,
    _preserve_previous_pair,
    _prune_recovery_pairs,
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


class FailingDestination:
    name = "test"

    def publish_and_verify(self, _source: Path) -> None:
        raise RuntimeError("synthetic destination failure")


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


def _named_pair(root: Path, stamp: str, job_id: str) -> tuple[Path, Path]:
    queue = root / f"{stamp}.sqlite3"
    broker = root / "broker" / f"{stamp}-requests.sqlite3"
    _queue_database(queue, (job_id,))
    _broker_database(broker, ((f"req-{job_id}", job_id),))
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
        "recovery_pair": "pair-daily-test",
        "pruned_broker_snapshots": 0,
        "local_recovery_status": "verified",
        "warnings": [],
        "verified": True,
    }
    archived_pair = root / "recovery-pairs" / "pair-daily-test"
    assert _archive_pair_metadata(archived_pair, root)["publication_verified"] is True
    assert not queue.samefile(archived_pair / "queue.sqlite3")
    assert not broker.samefile(archived_pair / "broker.sqlite3")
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


def test_verify_pair_accepts_self_contained_wal_snapshots_in_read_only_directory(
    tmp_path: Path,
    capsys,
) -> None:
    root = tmp_path / "readonly"
    root.mkdir()
    (root / "broker").mkdir()
    queue_source = tmp_path / "queue-source.sqlite3"
    broker_source = tmp_path / "broker-source.sqlite3"
    queue = root / "daily-wal.sqlite3"
    broker = root / "broker" / "daily-wal-requests.sqlite3"

    with sqlite3.connect(queue_source) as db:
        assert db.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
        db.execute("CREATE TABLE jobs (id TEXT PRIMARY KEY)")
        db.execute("INSERT INTO jobs VALUES ('job-wal')")
    with sqlite3.connect(broker_source) as db:
        assert db.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
        db.execute("CREATE TABLE requests (id TEXT PRIMARY KEY)")
        db.execute("CREATE TABLE attempts (request_id TEXT, job_id TEXT)")
        db.execute("INSERT INTO requests VALUES ('req-wal')")
        db.execute("INSERT INTO attempts VALUES ('req-wal', 'job-wal')")
    for source, target in ((queue_source, queue), (broker_source, broker)):
        with sqlite3.connect(source) as source_db, sqlite3.connect(target) as target_db:
            source_db.backup(target_db)
        for suffix in ("-wal", "-shm"):
            (Path(f"{target}{suffix}")).unlink(missing_ok=True)

    queue.chmod(0o444)
    broker.chmod(0o444)
    (root / "broker").chmod(0o555)
    root.chmod(0o555)
    try:
        assert main(["--verify-pair", str(queue), str(broker)]) == 0
        assert json.loads(capsys.readouterr().out) == {
            "status": "verified",
            "queue_jobs": 1,
            "broker_job_links": 1,
        }
    finally:
        root.chmod(0o755)
        (root / "broker").chmod(0o755)
        queue.chmod(0o644)
        broker.chmod(0o644)


def test_publish_accepts_relative_snapshot_paths(tmp_path: Path, monkeypatch) -> None:
    root = tmp_path / "backups"
    queue, broker = _paired_snapshots(root)
    _write(root / "knowledge" / "knowledge-test.dump", b"knowledge")
    destination = RecordingDestination()
    monkeypatch.chdir(root)

    report = publish_backups(
        root,
        destination,
        queue_snapshot=Path(queue.name),
        broker_snapshot=Path("broker") / broker.name,
    )

    assert report["verified"] is True
    assert destination.files["queue/daily-test.sqlite3"] == queue.read_bytes()


def test_previous_manifest_pair_is_archived_before_queue_snapshot_pruning(tmp_path: Path) -> None:
    root = tmp_path / "backups"
    queue, broker = _paired_snapshots(root)
    _write(root / "knowledge" / "knowledge-test.dump", b"knowledge")
    with pytest.raises(RuntimeError, match="synthetic destination failure"):
        publish_backups(root, FailingDestination(), queue_snapshot=queue, broker_snapshot=broker)

    archived = _preserve_previous_pair(root)
    assert archived == root / "recovery-pairs" / "pair-daily-test"
    metadata = _archive_pair_metadata(archived, root)
    assert metadata["publication_verified"] is False
    queue.unlink()
    broker.unlink()
    assert _validate_backup_pair(archived / "queue.sqlite3", archived / "broker.sqlite3") == {
        "queue_jobs": 1,
        "broker_job_links": 1,
    }


def test_backup_command_preserves_previous_pair_before_worker_backup_api(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    root = tmp_path / "backups"
    previous_queue, previous_broker = _paired_snapshots(root)
    _write(root / "knowledge" / "knowledge-test.dump", b"knowledge")
    with pytest.raises(RuntimeError, match="synthetic destination failure"):
        publish_backups(
            root,
            FailingDestination(),
            queue_snapshot=previous_queue,
            broker_snapshot=previous_broker,
        )

    current_queue = root / "daily-new.sqlite3"
    _queue_database(current_queue, ("job-new",))
    broker_source = tmp_path / "live-requests.sqlite3"
    _broker_database(broker_source, (("req-new", "job-new"),))

    def fake_worker_api(operation: str) -> dict[str, str]:
        assert operation == "backup"
        archived = root / "recovery-pairs" / "pair-daily-test"
        assert archived.is_dir()
        previous_queue.unlink()
        return {"backup_path": str(current_queue)}

    destination = RecordingDestination()
    monkeypatch.setattr("kiber_analyst.backup.api_call", fake_worker_api)
    monkeypatch.setattr(
        "kiber_analyst.backup.RcloneDestination",
        lambda *_args, **_kwargs: destination,
    )

    assert main(
        [
            "--destination",
            "archive:bucket/kiber-analyst",
            "--backup-root",
            str(root),
            "--broker-database",
            str(broker_source),
            "--rclone-config",
            str(tmp_path / "rclone.conf"),
        ]
    ) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["verified"] is True
    assert _archive_pair_metadata(root / "recovery-pairs" / "pair-daily-test", root)[
        "publication_verified"
    ] is False
    assert _archive_pair_metadata(root / "recovery-pairs" / "pair-daily-new", root)[
        "publication_verified"
    ] is True


def test_failed_publication_keeps_previous_pair_after_worker_rotation(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    root = tmp_path / "backups"
    previous_queue, previous_broker = _paired_snapshots(root)
    _write(root / "knowledge" / "knowledge-test.dump", b"knowledge")
    with pytest.raises(RuntimeError, match="synthetic destination failure"):
        publish_backups(
            root,
            FailingDestination(),
            queue_snapshot=previous_queue,
            broker_snapshot=previous_broker,
        )

    current_queue = root / "daily-new.sqlite3"
    _queue_database(current_queue, ("job-new",))
    broker_source = tmp_path / "live-requests.sqlite3"
    _broker_database(broker_source, (("req-new", "job-new"),))

    def fake_worker_api(operation: str) -> dict[str, str]:
        assert operation == "backup"
        archived = root / "recovery-pairs" / "pair-daily-test"
        assert archived.is_dir()
        previous_queue.unlink()
        return {"backup_path": str(current_queue)}

    monkeypatch.setattr("kiber_analyst.backup.api_call", fake_worker_api)
    monkeypatch.setattr(
        "kiber_analyst.backup.RcloneDestination",
        lambda *_args, **_kwargs: FailingDestination(),
    )

    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "--destination",
                "archive:bucket/kiber-analyst",
                "--backup-root",
                str(root),
                "--broker-database",
                str(broker_source),
                "--rclone-config",
                str(tmp_path / "rclone.conf"),
            ]
        )

    assert exc_info.value.code == 1
    assert "RuntimeError" in capsys.readouterr().err
    archived = root / "recovery-pairs" / "pair-daily-test"
    assert archived.is_dir()
    metadata = _archive_pair_metadata(archived, root)
    assert metadata["publication_verified"] is False
    assert not previous_queue.exists()
    assert _validate_backup_pair(archived / "queue.sqlite3", archived / "broker.sqlite3") == {
        "queue_jobs": 1,
        "broker_job_links": 1,
    }


def test_verified_pair_retention_prunes_only_old_complete_pairs(tmp_path: Path) -> None:
    root = tmp_path / "backups"
    queue_paths: list[Path] = []
    broker_paths: list[Path] = []
    _write(root / "knowledge" / "knowledge-test.dump", b"knowledge")
    unknown_dir = root / "recovery-pairs" / "pair-unknown"
    unknown_dir.mkdir(parents=True)
    (unknown_dir / "operator-data").write_text("preserve", encoding="utf-8")

    for index in range(RECOVERY_PAIRS_TO_KEEP + 1):
        stamp = f"daily-202611{index + 1:02d}T000000Z-{index:08x}"
        queue, broker = _named_pair(root, stamp, f"job-{index}")
        queue_paths.append(queue)
        broker_paths.append(broker)
        _archive_pair(
            root,
            queue,
            broker,
            publication_verified=True,
            manifest_name=f"manifest-{index}.json",
        )
        if len(queue_paths) > RECOVERY_PAIRS_TO_KEEP:
            queue_paths[-RECOVERY_PAIRS_TO_KEEP - 1].unlink()
        _prune_recovery_pairs(root)

    verified_pairs = [
        path for path in (root / "recovery-pairs").iterdir()
        if path.name.startswith("pair-daily-")
    ]
    assert len(verified_pairs) == RECOVERY_PAIRS_TO_KEEP
    assert unknown_dir.exists()
    assert len(list((root / "broker").glob("daily-*-requests.sqlite3"))) == RECOVERY_PAIRS_TO_KEEP
    assert not broker_paths[0].exists()
    assert all(path.exists() for path in broker_paths[1:])


def test_publish_stays_successful_if_local_recovery_archive_fails(tmp_path: Path, monkeypatch) -> None:
    root = tmp_path / "backups"
    queue, broker = _paired_snapshots(root)
    _write(root / "knowledge" / "knowledge-test.dump", b"knowledge")
    destination = RecordingDestination()

    def fail_archive(*_args, **_kwargs):
        raise BackupError("synthetic local archive failure")

    monkeypatch.setattr("kiber_analyst.backup._archive_pair", fail_archive)
    report = publish_backups(root, destination, queue_snapshot=queue, broker_snapshot=broker)

    assert destination.files["queue/daily-test.sqlite3"] == queue.read_bytes()
    assert report["verified"] is True
    assert report["local_recovery_status"] == "degraded"
    assert report["recovery_pair"] is None
    assert report["warnings"] == ["RECOVERY_RETENTION_MAINTENANCE_FAILED"]


def test_pair_retention_skips_archive_that_changes_before_pruning(tmp_path: Path, monkeypatch) -> None:
    root = tmp_path / "backups"
    queue_paths: list[Path] = []
    broker_paths: list[Path] = []
    for index in range(RECOVERY_PAIRS_TO_KEEP + 1):
        stamp = f"daily-202611{index + 1:02d}T000000Z-{index:08x}"
        queue, broker = _named_pair(root, stamp, f"job-{index}")
        queue_paths.append(queue)
        broker_paths.append(broker)
        _archive_pair(
            root,
            queue,
            broker,
            publication_verified=True,
            manifest_name=f"manifest-{index}.json",
        )
    queue_paths[0].unlink()

    original_metadata = _archive_pair_metadata
    stale_pair = root / "recovery-pairs" / f"pair-{queue_paths[0].stem}"
    calls = 0

    def fail_on_prune_recheck(pair_dir: Path, backup_root: Path):
        nonlocal calls
        if pair_dir == stale_pair:
            calls += 1
            if calls == 2:
                raise BackupError("synthetic concurrent metadata change")
        return original_metadata(pair_dir, backup_root)

    warnings: list[str] = []
    monkeypatch.setattr("kiber_analyst.backup._archive_pair_metadata", fail_on_prune_recheck)
    assert _prune_recovery_pairs(root, warnings=warnings) == 0
    assert calls == 2
    assert warnings == ["RECOVERY_PAIR_PRUNE_FAILED"]
    assert stale_pair.is_dir()
    assert broker_paths[0].is_file()

    monkeypatch.setattr("kiber_analyst.backup._archive_pair_metadata", original_metadata)
    assert _prune_recovery_pairs(root) == 1
    assert not stale_pair.exists()
    assert not broker_paths[0].exists()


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
