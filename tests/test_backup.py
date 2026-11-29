from __future__ import annotations

import hashlib
import json
import os
import shutil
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
    _stage_link,
    _validate_backup_pair,
    _validate_remote_root,
    main,
    publish_backups,
    snapshot_broker_database,
)
from kiber_analyst.broker import Broker
from kiber_analyst.gemini_quota import SCHEMA as GEMINI_QUOTA_SCHEMA
from kiber_analyst.jobqueue import QUEUE_SCHEMA_V2, QUEUE_SCHEMA_V4, JobStore
from kiber_analyst.jobqueue import SCHEMA as QUEUE_SCHEMA


class RecordingDestination:
    name = "test"

    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}

    def publish_and_verify(self, source: Path) -> None:
        self.files.update({
            path.relative_to(source).as_posix(): path.read_bytes()
            for path in source.rglob("*")
            if path.is_file()
        })


class FailingDestination:
    name = "test"

    def publish_and_verify(self, _source: Path) -> None:
        raise RuntimeError("synthetic destination failure")


def _write(path: Path, value: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(value)


def _queue_database(path: Path, job_ids: tuple[str, ...]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    worker_root = path.parent / f".{path.stem}-worker-schema"
    store = JobStore(worker_root, expected_uuid=None, require_mount=False)
    store.initialize()
    created = "2026-11-29T00:00:00+00:00"
    with store.connect() as db:
        for job_id in job_ids:
            fingerprint = hashlib.sha256(job_id.encode()).hexdigest()
            db.execute(
                """INSERT INTO jobs (
                    id,operation,command_json,fingerprint,idempotency_key,state,
                    created_at,updated_at,deadline_at
                ) VALUES (?,?,?,?,?,'done',?,?,?)""",
                (
                    job_id,
                    "embed",
                    "{}",
                    fingerprint,
                    f"test-{job_id}",
                    created,
                    created,
                    "2026-11-30T00:00:00+00:00",
                ),
            )
    target = sqlite3.connect(path)
    source = sqlite3.connect(store.db_path)
    try:
        source.backup(target)
    finally:
        target.close()
        source.close()

    shutil.rmtree(worker_root)


def _queue_database_version(path: Path, job_ids: tuple[str, ...], version: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(path) as db:
        db.executescript(QUEUE_SCHEMA + GEMINI_QUOTA_SCHEMA)
        db.execute("PRAGMA user_version=1")
        if version >= 2:
            db.executescript(QUEUE_SCHEMA_V2)
            db.execute("PRAGMA user_version=2")
        if version >= 3:
            db.execute(
                "ALTER TABLE jobs ADD COLUMN schedule_owner TEXT NOT NULL DEFAULT 'provider' "
                "CHECK(schedule_owner IN ('operator','provider'))"
            )
            db.execute("PRAGMA user_version=3")
        if version >= 4:
            db.executescript(QUEUE_SCHEMA_V4)
            db.execute("PRAGMA user_version=4")
        created = "2026-11-29T00:00:00+00:00"
        for job_id in job_ids:
            db.execute(
                """INSERT INTO jobs (
                    id,operation,command_json,fingerprint,idempotency_key,state,
                    created_at,updated_at,deadline_at
                ) VALUES (?,?,?,?,?,'done',?,?,?)""",
                (
                    job_id,
                    "embed",
                    "{}",
                    hashlib.sha256(job_id.encode()).hexdigest(),
                    f"test-{job_id}",
                    created,
                    created,
                    "2026-11-30T00:00:00+00:00",
                ),
            )
        db.execute(f"PRAGMA user_version={version}")


def _broker_database(
    path: Path,
    job_links: tuple[tuple[str, str], ...],
    *,
    foreign_keys: bool = True,
    orphan_request_ids: tuple[str, ...] = (),
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    broker_root = path.parent / f".{path.stem}-broker-schema"
    (broker_root / "broker").mkdir(parents=True)
    broker = Broker(broker_root, {})
    if not foreign_keys:
        broker.db.execute("PRAGMA foreign_keys=OFF")
        broker.db.execute("ALTER TABLE attempts RENAME TO attempts_with_fk")
        broker.db.execute(
            """CREATE TABLE attempts (
                request_id TEXT NOT NULL, attempt INTEGER NOT NULL,
                job_id TEXT NOT NULL UNIQUE, bound TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'queued', counts TEXT NOT NULL DEFAULT '{}',
                error_code TEXT, checked TEXT, PRIMARY KEY(request_id,attempt)
            )"""
        )
        broker.db.execute("DROP TABLE attempts_with_fk")
    orphan_set = set(orphan_request_ids)
    for request_id, job_id in job_links:
        if request_id not in orphan_set:
            broker.db.execute(
                """INSERT INTO requests (
                    id,owner,source,fingerprint,operation,argv,created,updated
                ) VALUES (?,?,?,?,?,?,?,?)""",
                (
                    request_id,
                    "test-owner",
                    f"source:{request_id}",
                    hashlib.sha256(request_id.encode()).hexdigest(),
                    "embed",
                    "[]",
                    "2026-11-29T00:00:00+00:00",
                    "2026-11-29T00:00:00+00:00",
                ),
            )
        broker.db.execute(
            "INSERT INTO attempts(request_id,attempt,job_id,bound) VALUES(?,1,?,?)",
            (request_id, job_id, "{}"),
        )
    broker.db.commit()
    target = sqlite3.connect(path)
    try:
        broker.db.backup(target)
    finally:
        target.close()
        broker.db.close()

    shutil.rmtree(broker_root)


def _make_project_search_request(path: Path) -> None:
    query = "release readiness"
    fingerprint = hashlib.sha256(b"project-search-request").hexdigest()
    argv = json.dumps(["search", query, "--project", "alpha", "--limit", "5", "--json"])
    with sqlite3.connect(path) as db:
        db.execute(
            """UPDATE requests SET source=?, fingerprint=?, operation='project-search', argv=?
               WHERE id='req-1'""",
            ("project:alpha", fingerprint, argv),
        )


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


def _pair_report(
    job_count: int, link_count: int, queue_version: int = 4
) -> dict[str, int | str]:
    return {
        "queue_jobs": job_count,
        "broker_job_links": link_count,
        "queue_schema_version": queue_version,
        "broker_schema_contract": "requests-attempts-v1",
    }


def _manifest_entry(manifest: dict[str, object], category: str, local_name: str) -> dict[str, object]:
    return next(
        item
        for item in manifest["files"]
        if item["category"] == category and item.get("local_name") == local_name
    )


@pytest.mark.parametrize("version", [1, 2, 3, 4])
def test_pair_validator_accepts_supported_application_queue_schemas(
    tmp_path: Path, version: int
) -> None:
    queue = tmp_path / f"queue-v{version}.sqlite3"
    broker = tmp_path / f"broker-v{version}.sqlite3"
    _queue_database_version(queue, (f"job-v{version}",), version)
    _broker_database(broker, ((f"req-v{version}", f"job-v{version}"),))

    assert _validate_backup_pair(queue, broker) == _pair_report(1, 1, version)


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

    assert report["manifest"].startswith("manifest-20261107T123456.000000Z-")
    assert report | {"manifest": "manifest-20261107T123456.000000Z"} == {
        "manifest": "manifest-20261107T123456.000000Z",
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
    manifest = json.loads(destination.files[f"manifests/{report['manifest']}"])
    assert manifest["destination_backend"] == "test"
    objects = {entry["remote_path"]: entry for entry in manifest["files"]}
    queue_entry = _manifest_entry(manifest, "queue", queue.name)
    broker_entry = _manifest_entry(manifest, "broker", broker.name)
    knowledge_entry = _manifest_entry(manifest, "knowledge", "knowledge-test.dump")
    assert objects[queue_entry["remote_path"]]["sha256"] == hashlib.sha256(queue.read_bytes()).hexdigest()
    assert objects[broker_entry["remote_path"]]["sha256"] == hashlib.sha256(
        broker.read_bytes()
    ).hexdigest()
    assert objects[knowledge_entry["remote_path"]]["size_bytes"] == len(b"knowledge snapshot")
    assert destination.files[queue_entry["remote_path"]] == queue.read_bytes()
    assert destination.files[broker_entry["remote_path"]] == broker.read_bytes()
    assert destination.files[knowledge_entry["remote_path"]] == b"knowledge snapshot"
    for category in ("queue", "broker", "knowledge"):
        sums = next(
            item for item in manifest["files"]
            if item["category"] == category and str(item["local_name"]).startswith("SHA256SUMS-")
        )
        content = destination.files[sums["remote_path"]].decode("utf-8")
        assert content.endswith("\n")
        expected, name = content.strip().split("  ", 1)
        local_file = (root / category / name) if category != "queue" else (root / name)
        assert name != "SHA256SUMS"
        assert expected == hashlib.sha256(local_file.read_bytes()).hexdigest()


def test_republishing_preserves_each_manifest_and_checksum_generation(tmp_path: Path) -> None:
    root = tmp_path / "backups"
    queue, broker = _paired_snapshots(root)
    _write(root / "knowledge" / "knowledge-test.dump", b"knowledge snapshot")
    destination = RecordingDestination()
    created = datetime(2026, 11, 29, 10, 0, tzinfo=timezone.utc)

    first = publish_backups(
        root, destination, queue_snapshot=queue, broker_snapshot=broker, now=created
    )
    first_manifest = destination.files[f"manifests/{first['manifest']}"]
    first_doc = json.loads(first_manifest)
    first_objects = {item["remote_path"]: item for item in first_doc["files"]}
    first_sum_paths = {
        item["remote_path"]
        for item in first_doc["files"]
        if str(item.get("local_name", "")).startswith("SHA256SUMS-")
    }
    first_sums_before = {path: destination.files[path] for path in first_sum_paths}

    second = publish_backups(
        root, destination, queue_snapshot=queue, broker_snapshot=broker, now=created
    )
    second_doc = json.loads(destination.files[f"manifests/{second['manifest']}"])

    assert first["manifest"] != second["manifest"]
    assert destination.files[f"manifests/{first['manifest']}"] == first_manifest
    assert first_sums_before == {path: destination.files[path] for path in first_sum_paths}
    assert set(first_objects).isdisjoint(item["remote_path"] for item in second_doc["files"])
    for document in (first_doc, second_doc):
        for item in document["files"]:
            payload = destination.files[item["remote_path"]]
            assert len(payload) == item["size_bytes"]
            assert hashlib.sha256(payload).hexdigest() == item["sha256"]


def test_publish_manifest_hashes_match_frozen_bytes_if_source_changes_before_staging_link(
    tmp_path: Path, monkeypatch
) -> None:
    root = tmp_path / "backups"
    queue, broker = _paired_snapshots(root)
    knowledge = root / "knowledge" / "knowledge-test.dump"
    _write(knowledge, b"snapshot-before-source-change")
    destination = RecordingDestination()
    original_stage_link = _stage_link
    changed = False

    def change_original_before_link(source: Path, target: Path) -> None:
        nonlocal changed
        if source.name == knowledge.name and not changed:
            knowledge.write_bytes(b"source-changed-after-freeze")
            changed = True
        original_stage_link(source, target)

    monkeypatch.setattr("kiber_analyst.backup._stage_link", change_original_before_link)
    with pytest.raises(BackupError, match="input changed while being prepared"):
        publish_backups(root, destination, queue_snapshot=queue, broker_snapshot=broker)

    assert changed
    assert destination.files == {}
    assert knowledge.read_bytes() == b"source-changed-after-freeze"


def test_backup_pair_rejects_broker_reference_missing_from_queue(tmp_path: Path) -> None:
    root = tmp_path / "backups"
    queue, broker = _paired_snapshots(root, job_ids=("job-present",), links=(("req", "job-missing"),))
    _write(root / "knowledge" / "knowledge-test.dump", b"knowledge")
    destination = RecordingDestination()

    with pytest.raises(BackupError, match="references jobs missing"):
        publish_backups(root, destination, queue_snapshot=queue, broker_snapshot=broker)

    assert destination.files == {}


def test_pair_validator_rejects_minimal_schemas_without_modifying_inputs(tmp_path: Path) -> None:
    queue = tmp_path / "minimal-queue.sqlite3"
    broker = tmp_path / "minimal-broker.sqlite3"
    with sqlite3.connect(queue) as db:
        db.execute("CREATE TABLE jobs (id TEXT PRIMARY KEY)")
        db.execute("PRAGMA user_version=4")
    with sqlite3.connect(broker) as db:
        db.execute("CREATE TABLE requests (id TEXT PRIMARY KEY)")
        db.execute("CREATE TABLE attempts (request_id TEXT, attempt INTEGER, job_id TEXT)")
    before = hashlib.sha256(queue.read_bytes()).hexdigest(), hashlib.sha256(broker.read_bytes()).hexdigest()

    with pytest.raises(BackupError, match="schema is incomplete"):
        _validate_backup_pair(queue, broker)

    assert before == (
        hashlib.sha256(queue.read_bytes()).hexdigest(),
        hashlib.sha256(broker.read_bytes()).hexdigest(),
    )


def test_pair_validator_checks_orphans_without_declared_foreign_keys(tmp_path: Path) -> None:
    queue = tmp_path / "queue.sqlite3"
    broker = tmp_path / "broker.sqlite3"
    _queue_database(queue, ("job-1",))
    _broker_database(
        broker,
        (("orphan-request", "job-1"),),
        foreign_keys=False,
        orphan_request_ids=("orphan-request",),
    )
    with sqlite3.connect(broker) as db:
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
    before = hashlib.sha256(queue.read_bytes()).hexdigest(), hashlib.sha256(broker.read_bytes()).hexdigest()

    with pytest.raises(BackupError, match="attempts for missing requests"):
        _validate_backup_pair(queue, broker)

    assert before == (
        hashlib.sha256(queue.read_bytes()).hexdigest(),
        hashlib.sha256(broker.read_bytes()).hexdigest(),
    )


def test_pair_validator_accepts_valid_links_without_foreign_key_declarations(
    tmp_path: Path,
) -> None:
    queue = tmp_path / "queue.sqlite3"
    broker = tmp_path / "broker.sqlite3"
    _queue_database(queue, ("job-1",))
    _broker_database(broker, (("req-1", "job-1"),), foreign_keys=False)

    assert _validate_backup_pair(queue, broker) == _pair_report(1, 1)


@pytest.mark.parametrize("table", ["audit_log", "project_search_scope"])
def test_pair_validator_rejects_incompatible_existing_broker_helpers_without_modifying_inputs(
    tmp_path: Path, table: str
) -> None:
    root = tmp_path / "backups"
    queue, broker = _paired_snapshots(root)
    if table == "project_search_scope":
        _make_project_search_request(broker)
    with sqlite3.connect(broker) as db:
        db.execute(f'DROP TABLE "{table}"')
        if table == "audit_log":
            db.execute("CREATE TABLE audit_log (seq INTEGER PRIMARY KEY)")
        else:
            db.execute("CREATE TABLE project_search_scope (request_id TEXT PRIMARY KEY)")
        db.commit()
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    before = queue.read_bytes(), broker.read_bytes()

    with pytest.raises(BackupError, match=f"Broker snapshot table {table} is incompatible"):
        _validate_backup_pair(queue, broker)

    assert (queue.read_bytes(), broker.read_bytes()) == before

    scratch = tmp_path / "restored-invalid"
    worker_root = scratch / "worker"
    worker_root.mkdir(parents=True)
    restored_queue = worker_root / "queue.db"
    restored_broker = scratch / "broker" / "requests.sqlite3"
    restored_broker.parent.mkdir()
    shutil.copyfile(queue, restored_queue)
    shutil.copyfile(broker, restored_broker)
    JobStore(worker_root, expected_uuid=None, require_mount=False).initialize()
    with pytest.raises(sqlite3.OperationalError):
        Broker(scratch, {})

    assert (queue.read_bytes(), broker.read_bytes()) == before


@pytest.mark.parametrize("table", ["audit_log", "project_search_scope"])
def test_pair_validator_accepts_app_created_missing_broker_helpers_and_restores(
    tmp_path: Path, table: str
) -> None:
    root = tmp_path / "backups"
    queue, broker = _paired_snapshots(root)
    if table == "project_search_scope":
        _make_project_search_request(broker)
    with sqlite3.connect(broker) as db:
        db.execute(f'DROP TABLE "{table}"')
        db.commit()
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    before = queue.read_bytes(), broker.read_bytes()

    assert _validate_backup_pair(queue, broker) == _pair_report(1, 1)

    scratch = tmp_path / "restored-missing-helper"
    worker_root = scratch / "worker"
    worker_root.mkdir(parents=True)
    restored_queue = worker_root / "queue.db"
    restored_broker = scratch / "broker" / "requests.sqlite3"
    restored_broker.parent.mkdir()
    shutil.copyfile(queue, restored_queue)
    shutil.copyfile(broker, restored_broker)
    worker = JobStore(worker_root, expected_uuid=None, require_mount=False)
    worker.initialize()
    broker_app = Broker(scratch, {})
    try:
        assert broker_app.db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
        ).fetchone() is not None
        if table == "project_search_scope":
            scope_row = broker_app.db.execute(
                "SELECT project, result_limit FROM project_search_scope WHERE request_id='req-1'"
            ).fetchone()
            assert tuple(scope_row) == ("alpha", 5)
        with worker.connect() as db:
            assert db.execute("SELECT count(*) FROM jobs").fetchone()[0] == 1
    finally:
        broker_app.db.close()

    assert (queue.read_bytes(), broker.read_bytes()) == before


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
    assert _validate_backup_pair(queue, snapshot) == _pair_report(2, 2)

    restored = tmp_path / "scratch-restored.sqlite3"
    with sqlite3.connect(f"file:{snapshot}?mode=ro", uri=True) as source_db, sqlite3.connect(restored) as target_db:
        source_db.backup(target_db)
    assert _validate_backup_pair(queue, restored) == _pair_report(2, 2)

    scratch_root = tmp_path / "application-restore"
    worker_root = scratch_root / "worker"
    worker_root.mkdir(parents=True)
    restored_queue = worker_root / "queue.db"
    restored_broker = scratch_root / "broker" / "requests.sqlite3"
    restored_broker.parent.mkdir(parents=True)
    with sqlite3.connect(f"file:{queue}?mode=ro", uri=True) as source_db, sqlite3.connect(
        restored_queue
    ) as target_db:
        source_db.backup(target_db)
    with sqlite3.connect(f"file:{snapshot}?mode=ro", uri=True) as source_db, sqlite3.connect(
        restored_broker
    ) as target_db:
        source_db.backup(target_db)

    assert _validate_backup_pair(restored_queue, restored_broker) == _pair_report(2, 2)
    worker = JobStore(worker_root, expected_uuid=None, require_mount=False)
    worker.initialize()
    with worker.connect() as db:
        assert db.execute("SELECT count(*) FROM jobs").fetchone()[0] == 2
        assert db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    broker_app = Broker(scratch_root, {})
    try:
        assert broker_app.db.execute("SELECT count(*) FROM requests").fetchone()[0] == 2
        assert broker_app.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 2
        assert broker_app.db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    finally:
        broker_app.db.close()


def test_backup_verify_pair_cli_is_read_only_and_returns_safe_summary(tmp_path: Path, capsys) -> None:
    root = tmp_path / "backups"
    queue, broker = _paired_snapshots(root)

    assert main(["--verify-pair", str(queue), str(broker)]) == 0
    assert json.loads(capsys.readouterr().out) == {
        "status": "verified",
        **_pair_report(1, 1),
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

    _queue_database_version(queue_source, ("job-wal",), 4)
    _broker_database(broker_source, (("req-wal", "job-wal"),))
    with sqlite3.connect(queue_source) as db:
        assert db.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
    with sqlite3.connect(broker_source) as db:
        assert db.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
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
            **_pair_report(1, 1),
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
    manifest = json.loads(destination.files[f"manifests/{report['manifest']}"])
    queue_entry = _manifest_entry(manifest, "queue", queue.name)
    assert destination.files[queue_entry["remote_path"]] == queue.read_bytes()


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
    assert _validate_backup_pair(archived / "queue.sqlite3", archived / "broker.sqlite3") == _pair_report(
        1, 1
    )


def test_preservation_reads_legacy_manifest_object_paths(tmp_path: Path) -> None:
    root = tmp_path / "backups"
    queue, broker = _named_pair(root, "daily-20261127T100000Z-00000001", "job-legacy")
    entries = []
    for category, path in (("queue", queue), ("broker", broker)):
        entries.append(
            {
                "category": category,
                "remote_path": f"{category}/{path.name}",
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                "size_bytes": path.stat().st_size,
            }
        )
    legacy_manifest = {
        "format_version": 1,
        "created_at": "2026-11-27T10:00:00+00:00",
        "destination_backend": "legacy",
        "files": entries,
    }
    manifest_path = root / "manifest-20261127T100000Z.json"
    _write(manifest_path, json.dumps(legacy_manifest).encode())

    archived = _preserve_previous_pair(root)

    assert archived == root / "recovery-pairs" / f"pair-{queue.stem}"
    assert _archive_pair_metadata(archived, root)["manifest_name"] == manifest_path.name


def test_failed_new_publication_preserves_freshest_pair_ahead_of_old_archive(
    tmp_path: Path,
) -> None:
    root = tmp_path / "backups"
    generation_base_ns = 1_700_000_000_000_000_000
    old_queue, old_broker = _named_pair(
        root, "daily-20261129T100000Z-ffffffff", "job-old"
    )
    os.utime(old_queue, ns=(generation_base_ns + 100, generation_base_ns + 100))
    old_archive = _archive_pair(
        root,
        old_queue,
        old_broker,
        publication_verified=True,
        manifest_name="manifest-old.json",
    )

    fresh_queue, fresh_broker = _named_pair(
        root, "daily-20261129T100000Z-00000002", "job-fresh"
    )
    freshest_ns = generation_base_ns + 200
    os.utime(fresh_queue, ns=(freshest_ns, freshest_ns))
    # The archive metadata was touched later than the newer snapshot. Generation
    # comparison must use the source snapshot time captured in pair.json.
    later_metadata_ns = generation_base_ns + 300
    os.utime(old_archive / "pair.json", ns=(later_metadata_ns, later_metadata_ns))
    _write(root / "knowledge" / "knowledge-test.dump", b"knowledge")
    with pytest.raises(RuntimeError, match="synthetic destination failure"):
        publish_backups(
            root,
            FailingDestination(),
            queue_snapshot=fresh_queue,
            broker_snapshot=fresh_broker,
            now=datetime(2026, 11, 29, 10, 1, tzinfo=timezone.utc),
        )

    fresh_archive = _preserve_previous_pair(root)

    assert fresh_archive == root / "recovery-pairs" / f"pair-{fresh_queue.stem}"
    assert old_archive.is_dir()
    assert _archive_pair_metadata(fresh_archive, root)["queue_source"] == fresh_queue.name
    fresh_queue.unlink()
    fresh_broker.unlink()
    assert _validate_backup_pair(
        fresh_archive / "queue.sqlite3", fresh_archive / "broker.sqlite3"
    ) == _pair_report(1, 1)
    assert _validate_backup_pair(
        old_archive / "queue.sqlite3", old_archive / "broker.sqlite3"
    ) == _pair_report(1, 1)


def test_preserve_rejects_same_snapshot_names_with_different_bytes_before_rotation(
    tmp_path: Path,
) -> None:
    root = tmp_path / "backups"
    stamp = "daily-20261129T100000Z-same"
    queue, broker = _named_pair(root, stamp, "job-original")
    archive = _archive_pair(
        root,
        queue,
        broker,
        publication_verified=True,
        manifest_name="manifest-original.json",
    )
    archive_before = {
        path.relative_to(archive).as_posix(): path.read_bytes()
        for path in archive.rglob("*")
        if path.is_file()
    }

    _queue_database(queue, ("job-replaced",))
    _broker_database(broker, (("req-job-replaced", "job-replaced"),))
    local_before = queue.read_bytes(), broker.read_bytes()

    with pytest.raises(BackupError, match="(?i)conflicting snapshot bytes"):
        _preserve_previous_pair(root)

    assert (queue.read_bytes(), broker.read_bytes()) == local_before
    assert archive_before == {
        path.relative_to(archive).as_posix(): path.read_bytes()
        for path in archive.rglob("*")
        if path.is_file()
    }


def test_preservation_stops_on_changed_existing_archive_without_replacing_it(
    tmp_path: Path,
) -> None:
    root = tmp_path / "backups"
    queue, broker = _named_pair(root, "daily-20261129T100000Z-00000003", "job-original")
    archive = _archive_pair(
        root,
        queue,
        broker,
        publication_verified=False,
        manifest_name=None,
    )
    archive_before = {
        path.relative_to(archive).as_posix(): path.read_bytes()
        for path in archive.rglob("*")
        if path.is_file()
    }
    _queue_database(queue, ("job-changed",))
    _broker_database(broker, (("req-job-changed", "job-changed"),))
    changed_queue_before = queue.read_bytes()
    changed_broker_before = broker.read_bytes()

    with pytest.raises(BackupError, match="(?i)conflicting snapshot bytes"):
        _preserve_previous_pair(root)

    assert archive_before == {
        path.relative_to(archive).as_posix(): path.read_bytes()
        for path in archive.rglob("*")
        if path.is_file()
    }
    assert queue.read_bytes() == changed_queue_before
    assert broker.read_bytes() == changed_broker_before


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
    assert _validate_backup_pair(archived / "queue.sqlite3", archived / "broker.sqlite3") == _pair_report(
        1, 1
    )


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

    manifest = json.loads(destination.files[f"manifests/{report['manifest']}"])
    queue_entry = _manifest_entry(manifest, "queue", queue.name)
    assert destination.files[queue_entry["remote_path"]] == queue.read_bytes()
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
