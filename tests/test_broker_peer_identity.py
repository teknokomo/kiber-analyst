"""Broker peer identity rules for a unit-scoped document transfer service."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from kiber_analyst import broker


def test_same_uid_transfer_peer_is_limited_to_dedicated_primary_gid() -> None:
    identity = {"client_uid": 994, "transfer_uid": 994, "transfer_gid": 981}

    assert broker._broker_peer_role(994, 981, **identity) == "document-transfer"
    assert broker._broker_peer_role(994, 984, **identity) == "client"
    broker._validate_peer_command("document-transfer", "document-upload-authorize")
    with pytest.raises(broker.Refused, match="COMMAND_NOT_ALLOWED"):
        broker._validate_peer_command("document-transfer", "project-list")
    broker._validate_peer_command("client", "project-list")
    with pytest.raises(broker.Refused, match="PEER_NOT_ALLOWED"):
        broker._broker_peer_role(1002, 981, **identity)


def test_legacy_distinct_transfer_uid_remains_supported() -> None:
    identity = {"client_uid": 994, "transfer_uid": 1002, "transfer_gid": None}

    assert broker._broker_peer_role(1002, 1002, **identity) == "document-transfer"
    assert broker._broker_peer_role(994, 984, **identity) == "client"
    with pytest.raises(broker.Refused, match="PEER_NOT_ALLOWED"):
        broker._broker_peer_role(1003, 1002, **identity)


def test_shared_uid_requires_a_dedicated_nss_unassigned_group(monkeypatch) -> None:
    monkeypatch.setattr(broker.grp, "getgrgid", lambda gid: SimpleNamespace(gr_gid=gid))
    monkeypatch.setattr(
        broker.pwd, "getpwuid", lambda uid: SimpleNamespace(pw_name="worker", pw_gid=984),
    )
    monkeypatch.setattr(broker.os, "getgrouplist", lambda _name, primary: [primary, 985])

    assert broker._transfer_peer_identity(
        "994", "980", client_uid=994, client_gid=984, client_groups={984},
    ) == (994, 980)

    with pytest.raises(broker.JobsError, match="must not be an account group"):
        broker._transfer_peer_identity(
            "994", "985", client_uid=994, client_gid=984, client_groups={984},
        )


@pytest.mark.parametrize(
    ("uid", "gid", "client_groups", "error"),
    [
        ("994", None, {984}, "requires a dedicated GID"),
        ("994", "984", {984}, "dedicated to its systemd unit"),
        ("1002", "981", {984}, "dedicated to its systemd unit"),
        ("not-a-uid", None, {984}, "peer UID is invalid"),
        ("994", "not-a-gid", {984}, "peer GID is invalid"),
    ],
)
def test_invalid_shared_transfer_peer_configuration_fails_closed(
    uid, gid, client_groups, error,
) -> None:
    with pytest.raises(broker.JobsError, match=error):
        broker._transfer_peer_identity(
            uid, gid, client_uid=994, client_gid=984, client_groups=client_groups,
        )


def test_transfer_gid_without_uid_is_rejected() -> None:
    with pytest.raises(broker.JobsError, match="GID requires a UID"):
        broker._transfer_peer_identity(
            None, "981", client_uid=994, client_gid=984, client_groups={984},
        )


def test_distinct_uid_compatibility_does_not_need_gid() -> None:
    assert broker._transfer_peer_identity(
        "1002", None, client_uid=994, client_gid=984, client_groups={984},
    ) == (1002, None)
