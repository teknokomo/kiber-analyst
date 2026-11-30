from __future__ import annotations

import fcntl
import os
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import pytest

from kiber_analyst import document_quota
from kiber_analyst.document_quota import (
    DocumentQuotaError,
    publish_policy,
    release,
    reserve,
)


def _root(path: Path) -> Path:
    path.mkdir(mode=0o700)
    path.chmod(0o700)
    (path / "document-uploads").mkdir(mode=0o700)
    (path / "document-store").mkdir(mode=0o700)
    (path / "document-work").mkdir(mode=0o700)
    return path


def test_shared_quota_serializes_concurrent_reservations_and_release(tmp_path: Path) -> None:
    root = _root(tmp_path / "data")
    publish_policy(root, storage_limit_bytes=10, min_free_bytes=0)
    barrier = threading.Barrier(2)

    def take_reservation() -> str:
        barrier.wait(timeout=5)
        return reserve(
            root, 6, storage_limit_bytes=10, min_free_bytes=0,
            excluded_paths=[],
        )

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(take_reservation) for _ in range(2)]
        outcomes = []
        for future in futures:
            try:
                outcomes.append(future.result(timeout=10))
            except DocumentQuotaError as exc:
                outcomes.append(exc.code)

    lease_ids = [item for item in outcomes if isinstance(item, str) and len(item) == 32]
    failures = [item for item in outcomes if isinstance(item, str) and item.startswith("DOCUMENT_")]
    assert len(lease_ids) == 1
    assert failures == ["DOCUMENT_STORAGE_QUOTA_EXCEEDED"]
    release(root, lease_ids[0])
    next_lease = reserve(root, 10, storage_limit_bytes=10, min_free_bytes=0, excluded_paths=[])
    release(root, next_lease)


def test_document_work_counts_toward_quota_before_another_reservation(tmp_path: Path) -> None:
    root = _root(tmp_path / "data")
    publish_policy(root, storage_limit_bytes=10, min_free_bytes=0)
    work = root / "document-work" / "0123456789abcdef0123456789abcdef"
    work.mkdir(mode=0o700)
    (work / "orphaned.partial").write_bytes(b"1234567")
    (work / "orphaned.partial").chmod(0o600)

    with pytest.raises(DocumentQuotaError) as full:
        reserve(root, 4, storage_limit_bytes=10, min_free_bytes=0, excluded_paths=[])

    assert full.value.code == "DOCUMENT_STORAGE_QUOTA_EXCEEDED"
    assert (work / "orphaned.partial").read_bytes() == b"1234567"


def test_active_workspace_is_reserved_and_growth_beyond_lease_fails_closed(
    tmp_path: Path,
) -> None:
    root = _root(tmp_path / "data")
    work_rel = "document-work/0123456789abcdef0123456789abcdef"
    work = root / work_rel
    lease = reserve(
        root, 8, storage_limit_bytes=10, min_free_bytes=0,
        excluded_paths=[], cleanup_paths=[work_rel],
    )
    work.mkdir(mode=0o700)
    (work / "segments.jsonl").write_bytes(b"1234567")
    (work / "segments.jsonl").chmod(0o600)

    with pytest.raises(DocumentQuotaError) as concurrent:
        reserve(
            root, 3, storage_limit_bytes=10, min_free_bytes=0, excluded_paths=[],
        )
    assert concurrent.value.code == "DOCUMENT_STORAGE_QUOTA_EXCEEDED"

    (work / "segments.jsonl").write_bytes(b"123456789")
    with pytest.raises(DocumentQuotaError) as overrun:
        reserve(root, 1, storage_limit_bytes=10, min_free_bytes=0, excluded_paths=[])
    assert overrun.value.code == "DOCUMENT_STORAGE_QUOTA_EXCEEDED"
    assert (work / "segments.jsonl").exists()

    (work / "segments.jsonl").unlink()
    work.rmdir()
    release(root, lease)


def test_concurrent_workspace_reservations_are_atomic(tmp_path: Path) -> None:
    root = _root(tmp_path / "data")
    publish_policy(root, storage_limit_bytes=10, min_free_bytes=0)
    barrier = threading.Barrier(2)

    def reserve_workspace(index: int) -> str:
        barrier.wait(timeout=5)
        return reserve(
            root, 6, storage_limit_bytes=10, min_free_bytes=0,
            excluded_paths=[],
            cleanup_paths=[f"document-work/{index:032x}"],
        )

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(reserve_workspace, index) for index in (1, 2)]
        outcomes = []
        for future in futures:
            try:
                outcomes.append(future.result(timeout=10))
            except DocumentQuotaError as exc:
                outcomes.append(exc.code)
    leases = [item for item in outcomes if len(item) == 32 and item.isalnum()]
    failures = [item for item in outcomes if item == "DOCUMENT_STORAGE_QUOTA_EXCEEDED"]
    assert len(leases) == len(failures) == 1
    release(root, leases[0])


def test_abandoned_reservation_cleans_only_its_marked_worktree(tmp_path: Path) -> None:
    root = _root(tmp_path / "data")
    relative = "document-work/0123456789abcdef0123456789abcdef"
    workdir = root / relative
    script = """
import sys
from pathlib import Path
from kiber_analyst.document_quota import reserve
root = Path(sys.argv[1])
work = root / sys.argv[2]
work.mkdir(mode=0o700, parents=True)
artifact = work / 'segments.jsonl'
artifact.write_text('incomplete', encoding='utf-8')
artifact.chmod(0o600)
reserve(root, 5, storage_limit_bytes=100, min_free_bytes=0,
        excluded_paths=[], cleanup_paths=[sys.argv[2]])
"""
    env = dict(os.environ)
    env["PYTHONPATH"] = str(Path(__file__).parents[1] / "src")
    completed = subprocess.run(
        [sys.executable, "-c", script, str(root), relative],
        cwd=Path(__file__).parents[1], env=env, check=False, timeout=10,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    assert completed.returncode == 0, completed.stderr.decode("utf-8", errors="replace")
    assert (workdir / "segments.jsonl").is_file()

    lease = reserve(root, 5, storage_limit_bytes=100, min_free_bytes=0, excluded_paths=[])

    assert not workdir.exists()
    reservations = list((root / ".document-quota-reservations").glob("*.json"))
    assert len(reservations) == 1
    release(root, lease)


def test_cleanup_io_error_releases_quota_lock_and_can_be_retried(
    tmp_path: Path, monkeypatch,
) -> None:
    root = _root(tmp_path / "data")
    relative = "document-work/0123456789abcdef0123456789abcdef"
    workdir = root / relative
    script = """
import sys
from pathlib import Path
from kiber_analyst.document_quota import reserve
root = Path(sys.argv[1])
work = root / sys.argv[2]
work.mkdir(mode=0o700, parents=True)
artifact = work / 'segments.jsonl'
artifact.write_text('incomplete', encoding='utf-8')
artifact.chmod(0o600)
reserve(root, 32, storage_limit_bytes=100, min_free_bytes=0,
        excluded_paths=[], cleanup_paths=[sys.argv[2]])
"""
    env = dict(os.environ)
    env["PYTHONPATH"] = str(Path(__file__).parents[1] / "src")
    completed = subprocess.run(
        [sys.executable, "-c", script, str(root), relative],
        cwd=Path(__file__).parents[1], env=env, check=False, timeout=10,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    assert completed.returncode == 0, completed.stderr.decode("utf-8", errors="replace")
    artifact = workdir / "segments.jsonl"
    before = len(os.listdir("/proc/self/fd"))

    def fail_cleanup(_path: Path) -> None:
        raise OSError("synthetic EIO")

    with monkeypatch.context() as patch:
        patch.setattr(document_quota.shutil, "rmtree", fail_cleanup)
        with pytest.raises(DocumentQuotaError) as unavailable:
            reserve(root, 1, storage_limit_bytes=100, min_free_bytes=0, excluded_paths=[])
        assert unavailable.value.code == "DOCUMENT_STORAGE_QUOTA_UNAVAILABLE"

    assert artifact.read_text(encoding="utf-8") == "incomplete"
    assert len(os.listdir("/proc/self/fd")) == before
    lease = reserve(root, 1, storage_limit_bytes=100, min_free_bytes=0, excluded_paths=[])
    assert not workdir.exists()
    release(root, lease)


def test_unrecognized_or_symlinked_storage_is_not_counted_or_removed(tmp_path: Path) -> None:
    root = _root(tmp_path / "data")
    external = tmp_path / "external"
    external.mkdir(mode=0o700)
    (external / "keep.txt").write_text("keep", encoding="utf-8")
    (root / "document-store" / "unexpected-link").symlink_to(external, target_is_directory=True)

    with pytest.raises(DocumentQuotaError) as unsafe:
        reserve(root, 1, storage_limit_bytes=100, min_free_bytes=0, excluded_paths=[])

    assert unsafe.value.code == "DOCUMENT_STORAGE_UNSAFE"
    assert (external / "keep.txt").read_text(encoding="utf-8") == "keep"


def test_quota_refusal_preserves_unrecognized_work_and_file_descriptors(tmp_path: Path) -> None:
    root = _root(tmp_path / "data")
    publish_policy(root, storage_limit_bytes=1, min_free_bytes=0)
    unrecognized = root / "document-work" / "unknown"
    unrecognized.mkdir(mode=0o700)
    sentinel = unrecognized / "keep.bin"
    sentinel.write_bytes(b"preserve")
    sentinel.chmod(0o600)
    before = len(os.listdir("/proc/self/fd"))

    with pytest.raises(DocumentQuotaError) as full:
        reserve(root, 1, storage_limit_bytes=1, min_free_bytes=0, excluded_paths=[])

    assert full.value.code == "DOCUMENT_STORAGE_QUOTA_EXCEEDED"
    assert sentinel.read_bytes() == b"preserve"
    assert len(os.listdir("/proc/self/fd")) == before


def test_lock_failure_closes_each_open_descriptor(tmp_path: Path, monkeypatch) -> None:
    root = _root(tmp_path / "data")
    before = len(os.listdir("/proc/self/fd"))

    def fail_lock(_descriptor: int, _operation: int) -> None:
        raise OSError("synthetic flock failure")

    monkeypatch.setattr(document_quota.fcntl, "flock", fail_lock)
    for _ in range(40):
        with pytest.raises(DocumentQuotaError) as unavailable:
            document_quota._lock(root)
        assert unavailable.value.code == "DOCUMENT_STORAGE_QUOTA_UNAVAILABLE"

    assert len(os.listdir("/proc/self/fd")) == before


def test_quota_lock_wait_is_bounded_and_closes_its_descriptor(tmp_path: Path, monkeypatch) -> None:
    root = _root(tmp_path / "data")
    monkeypatch.setattr(document_quota, "LOCK_WAIT_SECONDS", 0.03)
    before = len(os.listdir("/proc/self/fd"))
    holder = os.open(root / ".document-quota.lock", os.O_RDWR | os.O_CREAT, 0o600)
    fcntl.flock(holder, fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        with pytest.raises(DocumentQuotaError) as busy:
            reserve(root, 1, storage_limit_bytes=10, min_free_bytes=0, excluded_paths=[])
        assert busy.value.code == "DOCUMENT_STORAGE_QUOTA_UNAVAILABLE"
        assert len(os.listdir("/proc/self/fd")) == before + 1
    finally:
        fcntl.flock(holder, fcntl.LOCK_UN)
        os.close(holder)
    assert len(os.listdir("/proc/self/fd")) == before


def test_sparse_reserved_file_uses_actual_allocated_blocks(tmp_path: Path, monkeypatch) -> None:
    root = _root(tmp_path / "data")
    sparse = root / "document-uploads" / "sparse.partial"
    with sparse.open("wb") as stream:
        stream.truncate(1_000_000)
    sparse.chmod(0o600)
    if sparse.stat().st_blocks != 0:
        pytest.skip("filesystem allocates blocks for sparse files")
    monkeypatch.setattr(
        document_quota.shutil, "disk_usage",
        lambda _path: SimpleNamespace(total=100, used=90, free=10),
    )

    with pytest.raises(DocumentQuotaError) as full:
        reserve(
            root, 8, storage_limit_bytes=100, min_free_bytes=5,
            excluded_paths=["document-uploads/sparse.partial"],
        )

    assert full.value.code == "DOCUMENT_STORAGE_QUOTA_EXCEEDED"


def test_sparse_workspace_keeps_unallocated_reservation_until_blocks_exist(
    tmp_path: Path, monkeypatch,
) -> None:
    root = _root(tmp_path / "data")
    work_rel = "document-work/0123456789abcdef0123456789abcdef"
    work = root / work_rel
    lease = reserve(
        root, 1_000_000, storage_limit_bytes=2_000_000, min_free_bytes=0,
        excluded_paths=[], cleanup_paths=[work_rel],
    )
    work.mkdir(mode=0o700)
    sparse = work / "segments.jsonl"
    with sparse.open("wb") as stream:
        stream.truncate(1_000_000)
    sparse.chmod(0o600)
    if sparse.stat().st_blocks != 0:
        release(root, lease)
        pytest.skip("filesystem allocates blocks for sparse files")

    assert document_quota._directory_usage(work) == (1_000_000, 0)
    monkeypatch.setattr(
        document_quota.shutil, "disk_usage",
        lambda _path: SimpleNamespace(total=2_000_000, used=999_995, free=1_000_005),
    )
    with pytest.raises(DocumentQuotaError) as full:
        reserve(
            root, 4, storage_limit_bytes=2_000_000, min_free_bytes=10,
            excluded_paths=[],
        )

    assert full.value.code == "DOCUMENT_STORAGE_QUOTA_EXCEEDED"
    release(root, lease)
