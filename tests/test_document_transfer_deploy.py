"""Deployment socket paths do not share the worker runtime directory."""

from __future__ import annotations

import json
import os
import stat
from pathlib import Path
from uuid import uuid4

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
    assert "--config /etc/kiber-analyst/document-transfer/config.json" in unit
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


@pytest.mark.skipif(os.geteuid() != 0, reason="requires root to create service-owned config fixtures")
def test_transfer_config_requires_root_owned_service_group_directory() -> None:
    config_root = Path("/etc/kiber-analyst")
    made_config_root = False
    try:
        config_root.mkdir(mode=0o755)
        made_config_root = True
    except FileExistsError:
        pass
    root_info = config_root.lstat()
    assert (root_info.st_uid == 0 and stat.S_ISDIR(root_info.st_mode)
            and not stat.S_IMODE(root_info.st_mode) & 0o022)

    directory = config_root / f"test-transfer-{uuid4().hex}"
    directory.mkdir(mode=0o750)
    os.chown(directory, 0, os.getegid())
    os.chmod(directory, 0o750)
    config_path = directory / "config.json"
    config_path.write_text(json.dumps({
        "version": 1,
        "socket_path": "/run/kiber-transfer/document-transfer.sock",
        "data_root": "/var/lib/kiber-analyst",
        "broker_socket": "/run/kiber-analyst/broker.sock",
        "allowed_uids": [12345],
        "socket_gid": 23456,
        "storage_limit_bytes": 4_000_000_000,
        "min_free_bytes": 0,
    }), encoding="utf-8")
    os.chown(config_path, 0, os.getegid())
    os.chmod(config_path, 0o640)
    try:
        assert document_transfer.load_config(str(config_path))["version"] == 1

        os.chmod(directory, 0o770)
        with pytest.raises(document_transfer.DocumentTransferError) as exc_info:
            document_transfer.load_config(str(config_path))
        assert exc_info.value.code == "DOCUMENT_STORAGE_UNSAFE"

        os.chmod(directory, 0o750)
        os.chown(directory, 0, os.getegid() + 1)
        with pytest.raises(document_transfer.DocumentTransferError) as group_info:
            document_transfer.load_config(str(config_path))
        assert group_info.value.code == "DOCUMENT_STORAGE_UNSAFE"

        os.chown(directory, 0, os.getegid())
        os.chown(config_path, 0, os.getegid() + 1)
        with pytest.raises(document_transfer.DocumentTransferError) as file_group_info:
            document_transfer.load_config(str(config_path))
        assert file_group_info.value.code == "DOCUMENT_TRANSFER_CONFIG_INVALID"

        os.chown(config_path, 0, os.getegid())
        config_path.chmod(0o600)
        with pytest.raises(document_transfer.DocumentTransferError) as mode_info:
            document_transfer.load_config(str(config_path))
        assert mode_info.value.code == "DOCUMENT_TRANSFER_CONFIG_INVALID"
    finally:
        config_path.unlink(missing_ok=True)
        directory.rmdir()
        if made_config_root:
            config_root.rmdir()
