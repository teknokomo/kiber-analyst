from __future__ import annotations

import hashlib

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
