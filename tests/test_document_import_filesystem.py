from __future__ import annotations

import errno
import hashlib
import os

import pytest

from kiber_analyst import document_import
from kiber_analyst.document_import import DocumentImportError


def test_upload_path_rejects_traversal_and_symlink_components(tmp_path):
    data_root = tmp_path / "data"
    data_root.mkdir(mode=0o700)
    uploads = data_root / "document-uploads"
    uploads.mkdir(mode=0o700)
    nested = uploads / "nested"
    nested.mkdir(mode=0o700)
    outside = tmp_path / "outside.txt"
    outside.write_text("private", encoding="utf-8")
    outside.chmod(0o600)
    link = nested / "linked.txt"
    link.symlink_to(outside)

    with pytest.raises(DocumentImportError) as outside_path:
        document_import._safe_upload_path(outside, data_root)
    assert outside_path.value.code == "UNSAFE_UPLOAD_PATH"
    with pytest.raises(DocumentImportError) as linked_file:
        document_import._safe_upload_path(link, data_root)
    assert linked_file.value.code == "UNSAFE_UPLOAD_PATH"

    linked_directory = uploads / "linked-dir"
    linked_directory.symlink_to(nested, target_is_directory=True)
    with pytest.raises(DocumentImportError) as linked_parent:
        document_import._safe_upload_path(linked_directory / "missing.txt", data_root)
    assert linked_parent.value.code == "UNSAFE_UPLOAD_PATH"


def test_storage_key_rejects_traversal_and_symlink(tmp_path):
    data_root = tmp_path / "data"
    data_root.mkdir(mode=0o700)
    store = data_root / "document-store"
    store.mkdir(mode=0o700)
    project = store / "project-id"
    project.mkdir(mode=0o700)
    outside = tmp_path / "outside.blob"
    outside.write_bytes(b"outside")
    outside.chmod(0o600)
    (project / "linked.blob").symlink_to(outside)

    with pytest.raises(DocumentImportError) as traversal:
        document_import._object_path(data_root, "../outside.blob")
    assert traversal.value.code == "STORAGE_KEY_INVALID"
    with pytest.raises(DocumentImportError) as linked:
        document_import._object_path(data_root, "project-id/linked.blob")
    assert linked.value.code == "STORAGE_OBJECT_INVALID"


def test_immutable_copy_is_create_only_and_hash_checked(tmp_path):
    data_root = tmp_path / "data"
    data_root.mkdir(mode=0o700)
    source = data_root / "source.txt"
    payload = b"immutable payload\n"
    source.write_bytes(payload)
    source.chmod(0o600)
    digest = hashlib.sha256(payload).hexdigest()
    target = data_root / "document-store" / "project" / "source" / "v1.blob"

    assert document_import._copy_immutable(
        source, target, root=data_root, expected_sha256=digest, expected_size=len(payload)
    ) is True
    source.write_bytes(b"changed after publication")
    assert target.read_bytes() == payload
    source.write_bytes(payload)
    source.chmod(0o600)
    assert document_import._copy_immutable(
        source, target, root=data_root, expected_sha256=digest, expected_size=len(payload)
    ) is False
    assert target.read_bytes() == payload

    conflict = target.parent / "conflict.blob"
    conflict.write_bytes(b"different")
    conflict.chmod(0o600)
    with pytest.raises(DocumentImportError) as error:
        document_import._copy_immutable(
            source, conflict, root=data_root, expected_sha256=digest, expected_size=len(payload)
        )
    assert error.value.code == "STORAGE_CONFLICT"


@pytest.mark.parametrize(
    ("failure_stage", "error_number", "expected_stage"),
    [
        ("fsync", errno.ENOSPC, "temporary_fsync"),
        ("link", errno.EACCES, "publish_link"),
    ],
)
def test_immutable_copy_reports_only_safe_storage_diagnostic(
    tmp_path, monkeypatch, failure_stage, error_number, expected_stage,
):
    data_root = tmp_path / "data"
    data_root.mkdir(mode=0o700)
    source = data_root / "source.txt"
    payload = b"private document bytes"
    source.write_bytes(payload)
    source.chmod(0o600)
    target = data_root / "document-store" / "project" / "source" / "v1.blob"

    def fail(*_args, **_kwargs):
        raise OSError(error_number, "private path and payload must not escape", "/private/doc.md")

    original = getattr(os, failure_stage)
    monkeypatch.setattr(os, failure_stage, fail)
    with pytest.raises(DocumentImportError) as raised:
        document_import._copy_immutable(
            source,
            target,
            root=data_root,
            expected_sha256=hashlib.sha256(payload).hexdigest(),
            expected_size=len(payload),
        )

    error = raised.value
    assert error.code == "STORAGE_WRITE_FAILED"
    assert error.diagnostic == {
        "stage": expected_stage,
        "errno": errno.errorcode[error_number],
    }
    assert "/private/doc.md" not in str(error)
    assert "private document bytes" not in str(error)
    assert error.__cause__ is None
    assert document_import.DocumentImportError(
        "STORAGE_WRITE_FAILED",
        "safe",
        diagnostic={"stage": "../../private", "errno": "EACCES"},
    ).diagnostic is None
    monkeypatch.setattr(os, failure_stage, original)


@pytest.mark.parametrize(
    ("failure_stage", "blocked_child"),
    [
        ("target_directory", "project"),
        ("temporary_directory", "attempt"),
    ],
)
def test_directory_creation_oserror_reports_stage_through_real_helper(
    tmp_path, monkeypatch, failure_stage, blocked_child,
):
    data_root = tmp_path / "data"
    data_root.mkdir(mode=0o700)
    source = data_root / "source.txt"
    payload = b"private document bytes"
    source.write_bytes(payload)
    source.chmod(0o600)

    blocked = data_root / "blocked"
    blocked.mkdir(mode=0o700)
    blocked.chmod(0o500)
    if failure_stage == "target_directory":
        target = blocked / "project" / "source" / "v1.blob"
        temporary = target.with_name(".v1.blob.partial")
    else:
        target = data_root / "document-store" / "project" / "source" / "v1.blob"
        temporary = blocked / "attempt" / "object.partial"

    # CI normally runs as an unprivileged user, so the mode above produces an
    # actual EACCES from the operating system. Keep this deterministic when a
    # developer happens to run pytest as root, while still executing the real
    # directory helper and its OSError translation.
    if os.geteuid() == 0 or os.access(blocked, os.W_OK):
        denied_path = blocked / blocked_child
        original_mkdir = type(blocked).mkdir

        def fail_one_mkdir(path, mode=0o777, parents=False, exist_ok=False):
            if path == denied_path:
                raise PermissionError(errno.EACCES, "Permission denied", str(path))
            return original_mkdir(path, mode=mode, parents=parents, exist_ok=exist_ok)

        monkeypatch.setattr(type(blocked), "mkdir", fail_one_mkdir)

    with pytest.raises(DocumentImportError) as raised:
        document_import._copy_immutable(
            source,
            target,
            root=data_root,
            expected_sha256=hashlib.sha256(payload).hexdigest(),
            expected_size=len(payload),
            temporary_path=temporary,
        )

    assert raised.value.code == "STORAGE_WRITE_FAILED"
    assert raised.value.diagnostic == {
        "stage": failure_stage,
        "errno": "EACCES",
    }
    assert str(tmp_path) not in str(raised.value)
    assert "private document bytes" not in str(raised.value)
