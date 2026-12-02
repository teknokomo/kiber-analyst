"""Deployment socket paths do not share the worker runtime directory."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from kiber_analyst import document_transfer

ROOT = Path(__file__).resolve().parents[1]


def test_transfer_unit_uses_a_private_dedicated_runtime_directory() -> None:
    unit = (ROOT / "deploy/systemd/kiber-analyst-document-transfer.service").read_text()
    service_config = json.loads(
        (ROOT / "config/document-transfer-service.example.json").read_text()
    )
    client_config = json.loads(
        (ROOT / "config/document-transfer-client.example.json").read_text()
    )

    assert "RuntimeDirectory=kiber-analyst-document-transfer" in unit
    assert "RuntimeDirectoryMode=0711" in unit
    assert "SupplementaryGroups=kiber-export kiber-broker-client" in unit
    assert "StateDirectory=kiber-analyst" not in unit
    assert "RuntimeDirectory=kiber-analyst\n" not in unit
    assert "ReadWritePaths=/run/kiber-analyst-document-transfer /var/lib/kiber-analyst" in unit
    assert service_config["socket_path"] == client_config["socket_path"]
    assert service_config["socket_path"].startswith(
        "/run/kiber-analyst-document-transfer/"
    )


def test_service_socket_directory_requires_service_owner_and_mode(tmp_path: Path) -> None:
    directory = tmp_path / "socket-dir"
    directory.mkdir(mode=0o711)
    os.chmod(directory, 0o711)
    document_transfer._verify_socket_directory(directory)

    os.chmod(directory, 0o731)
    with pytest.raises(document_transfer.DocumentTransferError) as exc_info:
        document_transfer._verify_socket_directory(directory)
    assert exc_info.value.code == "DOCUMENT_TRANSFER_SOCKET_DIRECTORY_UNSAFE"


def test_transfer_socket_chain_allows_only_the_verified_search_directory(tmp_path: Path) -> None:
    directory = tmp_path / "socket-dir"
    directory.mkdir(mode=0o711)
    os.chmod(directory, 0o711)
    with pytest.raises(document_transfer.DocumentTransferError) as exc_info:
        document_transfer._verify_directory_chain(directory, final_owner=os.geteuid())
    assert exc_info.value.code == "DOCUMENT_STORAGE_UNSAFE"
    document_transfer._verify_directory_chain(
        directory, final_owner=os.geteuid(), allow_final_search=True,
    )
    os.chmod(directory, 0o751)
    with pytest.raises(document_transfer.DocumentTransferError) as unsafe_info:
        document_transfer._verify_directory_chain(
            directory, final_owner=os.geteuid(), allow_final_search=True,
        )
    assert unsafe_info.value.code == "DOCUMENT_STORAGE_UNSAFE"


def test_service_rejects_symlinked_socket_directory(tmp_path: Path) -> None:
    target = tmp_path / "target"
    target.mkdir(mode=0o711)
    os.chmod(target, 0o711)
    link = tmp_path / "link"
    link.symlink_to(target, target_is_directory=True)
    with pytest.raises(document_transfer.DocumentTransferError) as exc_info:
        document_transfer._verify_socket_directory(link)
    assert exc_info.value.code == "DOCUMENT_TRANSFER_SOCKET_DIRECTORY_UNSAFE"
