from __future__ import annotations

import os
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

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
(work / 'segments.jsonl').write_text('incomplete', encoding='utf-8')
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
