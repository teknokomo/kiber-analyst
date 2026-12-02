"""Broker authorization follows per-message Linux credentials."""

from __future__ import annotations

import array
import grp
import json
import os
import pwd
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

from kiber_analyst import broker


def test_linux_ucred_uses_unsigned_uid_and_gid_fields() -> None:
    high_uid, high_gid = 3_500_000_000, 3_000_000_000
    encoded = broker._UCRED.pack(123, high_uid, high_gid)
    assert len(encoded) == 12
    assert broker._UCRED.unpack(encoded) == (123, high_uid, high_gid)
    assert broker._broker_peer_role(
        high_uid, high_gid, client_uids=frozenset(),
        transfer_uid=high_uid, transfer_gid=high_gid,
    ) == "document-transfer"


def test_client_uid_configuration_is_explicit_and_validated() -> None:
    assert broker._broker_client_uids("994", "1001,1002", default_uid=900) == frozenset(
        {994, 1001, 1002}
    )
    assert broker._broker_client_uids(None, None, default_uid=900) == frozenset({900})
    for primary, additional in (("0", None), ("994", "994"), ("994", "1001,"),
                                ("994", " 1001"), ("-1", None)):
        with pytest.raises(broker.JobsError):
            broker._broker_client_uids(primary, additional, default_uid=900)


def test_transfer_identity_validates_unsigned_dedicated_gid(monkeypatch) -> None:
    high_gid = 3_000_000_000
    monkeypatch.setattr(broker.grp, "getgrgid", lambda gid: SimpleNamespace(gr_gid=gid))
    monkeypatch.setattr(
        broker.pwd, "getpwuid", lambda _uid: SimpleNamespace(pw_name="worker", pw_gid=984),
    )
    monkeypatch.setattr(broker.os, "getgrouplist", lambda _name, primary: [primary, 985])
    assert broker._transfer_peer_identity(
        "994", str(high_gid), client_uids=frozenset({1001}),
    ) == (994, high_gid)
    with pytest.raises(broker.JobsError, match="must not be an account group"):
        broker._transfer_peer_identity("994", "985", client_uids=frozenset({1001}))


def test_ambiguous_transfer_identity_is_rejected() -> None:
    with pytest.raises(broker.JobsError, match="separate from broker client UIDs"):
        broker._transfer_peer_identity("994", None, client_uids=frozenset({994}))
    with pytest.raises(broker.JobsError, match="GID requires a UID"):
        broker._transfer_peer_identity(None, "981", client_uids=frozenset({994}))
    with pytest.raises(broker.JobsError, match="UID is invalid"):
        broker._transfer_peer_identity("bad", None, client_uids=frozenset({994}))
    with pytest.raises(broker.JobsError, match="separate from broker client UIDs"):
        broker._transfer_peer_identity("994", "981", client_uids=frozenset({994}))


def test_telegram_transfer_requires_a_dedicated_primary_gid(monkeypatch) -> None:
    monkeypatch.setattr(broker.grp, "getgrgid", lambda gid: SimpleNamespace(gr_gid=gid))
    monkeypatch.setattr(
        broker.pwd, "getpwuid", lambda _uid: SimpleNamespace(pw_name="worker", pw_gid=984),
    )
    monkeypatch.setattr(broker.os, "getgrouplist", lambda _name, primary: [primary, 985])
    assert broker._telegram_transfer_peer_identity(
        "994", "983", client_uids=frozenset({1001}),
    ) == (994, 983)
    with pytest.raises(broker.JobsError, match="GID is required"):
        broker._telegram_transfer_peer_identity("994", None, client_uids=frozenset({1001}))
    with pytest.raises(broker.JobsError, match="must not be an account group"):
        broker._telegram_transfer_peer_identity("994", "985", client_uids=frozenset({1001}))
    with pytest.raises(broker.JobsError, match="separate from broker client UIDs"):
        broker._telegram_transfer_peer_identity("994", "983", client_uids=frozenset({994}))


def test_restricted_peer_identity_pairs_must_not_overlap() -> None:
    broker._validate_restricted_peer_identities((994, 990), (994, 991))
    broker._validate_restricted_peer_identities((994, None), (995, 991))
    with pytest.raises(broker.JobsError, match="identities overlap"):
        broker._validate_restricted_peer_identities((994, 990), (994, 990))
    with pytest.raises(broker.JobsError, match="identities overlap"):
        broker._validate_restricted_peer_identities((994, None), (994, 991))


def test_roles_preserve_ordinary_access_and_restrict_transfer() -> None:
    identity = {
        "client_uids": frozenset({994}), "transfer_uid": 1002, "transfer_gid": None,
    }
    assert broker._broker_peer_role(1002, 1002, **identity) == "document-transfer"
    assert broker._broker_peer_role(994, 984, **identity) == "client"
    with pytest.raises(broker.Refused, match="PEER_NOT_ALLOWED"):
        broker._broker_peer_role(1003, 1002, **identity)
    broker._validate_peer_command("client", "project-list")
    broker._validate_peer_command("document-transfer", "document-upload-authorize")
    with pytest.raises(broker.Refused, match="COMMAND_NOT_ALLOWED"):
        broker._validate_peer_command("document-transfer", "project-list")
    with pytest.raises(broker.Refused, match="COMMAND_NOT_ALLOWED"):
        broker._validate_peer_command("client", "document-upload-authorize")


def test_shared_uid_uses_distinct_restricted_primary_gid_roles() -> None:
    identity = {
        "client_uids": frozenset({1001}),
        "transfer_uid": 994,
        "transfer_gid": 990,
        "telegram_transfer_uid": 994,
        "telegram_transfer_gid": 991,
    }
    assert broker._broker_peer_role(994, 990, **identity) == "document-transfer"
    assert broker._broker_peer_role(994, 991, **identity) == "telegram-transfer"
    with pytest.raises(broker.Refused, match="PEER_NOT_ALLOWED"):
        broker._broker_peer_role(994, 984, **identity)
    broker._validate_peer_command("telegram-transfer", "project-list")
    broker._validate_peer_command("telegram-transfer", "source-add")
    with pytest.raises(broker.Refused, match="COMMAND_NOT_ALLOWED"):
        broker._validate_peer_command("telegram-transfer", "document-upload-authorize")
    with pytest.raises(broker.Refused, match="COMMAND_NOT_ALLOWED"):
        broker._validate_peer_command("telegram-transfer", "ingest")
    with pytest.raises(broker.Refused, match="COMMAND_NOT_ALLOWED"):
        broker._validate_peer_command("document-transfer", "source-add")


def test_shared_uid_transfer_rejects_process_without_dedicated_gid() -> None:
    shared = {
        "client_uids": frozenset({1001}), "transfer_uid": 994,
        "transfer_gid": 3_000_000_000,
    }
    with pytest.raises(broker.Refused, match="PEER_NOT_ALLOWED"):
        broker._broker_peer_role(994, 984, **shared)
    assert broker._broker_peer_role(994, 3_000_000_000, **shared) == "document-transfer"


class _FakeBroker:
    def __init__(self) -> None:
        self.calls: list[str] = []

    def audit_start(self, _owner: str, _command: str) -> int:
        return 1

    def audit(self, *_args, **_kwargs) -> None:
        return None

    def handle(self, _owner: str, command: str, *_args: str) -> dict:
        self.calls.append(command)
        return {"authorized": True}


def _running_server(directory: Path, *, client_uids: frozenset[int], transfer_uid: int | None,
                    transfer_gid: int | None, telegram_transfer_uid: int | None = None,
                    telegram_transfer_gid: int | None = None):
    path = directory / "broker.sock"
    server = broker._BrokerUnixStreamServer(str(path), broker.Handler)
    server.client_uids = client_uids
    server.document_transfer_uid = transfer_uid
    server.document_transfer_gid = transfer_gid
    server.telegram_transfer_uid = telegram_transfer_uid
    server.telegram_transfer_gid = telegram_transfer_gid
    server.broker = _FakeBroker()
    path.chmod(0o666)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread, path


def test_handler_accepts_current_client_and_rejects_passed_descriptors(tmp_path) -> None:
    before = len(os.listdir("/proc/self/fd"))
    server, thread, path = _running_server(
        tmp_path, client_uids=frozenset({os.getuid()}), transfer_uid=None, transfer_gid=None,
    )
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
            client.connect(str(path))
            client.sendall(b'["project-list"]\n')
            assert json.loads(client.makefile("rb").readline()) == {
                "ok": True, "authorized": True,
            }
        read_fd, write_fd = os.pipe()
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
                client.connect(str(path))
                client.sendmsg(
                    [b'["project-list"]\n'],
                    [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", [read_fd]))],
                )
                assert json.loads(client.makefile("rb").readline()) == {
                    "ok": False, "error_code": "INVALID_REQUEST",
                }
        finally:
            os.close(read_fd)
            os.close(write_fd)
        assert server.broker.calls == ["project-list"]
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)
    assert len(os.listdir("/proc/self/fd")) == before


def test_broker_server_fails_closed_without_cloexec_credential_receive(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(broker.socket, "MSG_CMSG_CLOEXEC", 0)
    with pytest.raises(broker.JobsError, match="per-message credentials"):
        broker._BrokerUnixStreamServer(str(tmp_path / "broker.sock"), broker.Handler)
    assert not (tmp_path / "broker.sock").exists()


@pytest.mark.skipif(os.geteuid() != 0, reason="requires root to exercise kernel UIDs/GIDs")
def test_passed_socket_uses_sender_identity_after_connector_exits() -> None:
    client_account = pwd.getpwnam("nobody")
    transfer_account = pwd.getpwnam("daemon")
    high_gid = 3_000_000_000
    directory = Path(tempfile.mkdtemp(prefix="kiber-broker-peer-"))
    directory.chmod(0o711)
    server, thread, path = _running_server(
        directory, client_uids=frozenset({client_account.pw_uid}),
        transfer_uid=transfer_account.pw_uid,
        transfer_gid=high_gid,
    )
    handoff_parent, handoff_child = socket.socketpair()
    passed_fd = -1
    connector = r"""
import array, os, socket, sys
os.setgroups([]); os.setgid(int(sys.argv[3])); os.setuid(int(sys.argv[4]))
client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM); client.connect(sys.argv[1])
handoff = socket.socket(fileno=int(sys.argv[2]))
handoff.sendmsg([b'x'], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array('i', [client.fileno()]))])
client.close(); handoff.close()
"""
    sender = r"""
import json, os, socket, sys
os.setgroups([]); os.setgid(int(sys.argv[2])); os.setuid(int(sys.argv[3]))
conn = socket.socket(fileno=int(sys.argv[1]))
conn.sendall(json.dumps(["project-list"]).encode() + bytes([10]))
data = bytearray()
while not data.endswith(bytes([10])):
 chunk = conn.recv(4096)
 if not chunk: break
 data.extend(chunk)
print(json.dumps(json.loads(data)))
"""
    try:
        connected = subprocess.run(
            [sys.executable, "-c", connector, str(path), str(handoff_child.fileno()),
             str(client_account.pw_gid), str(client_account.pw_uid)],
            pass_fds=(handoff_child.fileno(),), check=False, capture_output=True, text=True,
        )
        handoff_child.close()
        assert connected.returncode == 0, connected.stderr
        _data, ancillary, flags, _addr = handoff_parent.recvmsg(
            1, socket.CMSG_SPACE(array.array("i").itemsize),
        )
        assert not flags
        descriptor_data = next(data for level, kind, data in ancillary
                                if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS)
        descriptors = array.array("i")
        itemsize = array.array("i").itemsize
        descriptors.frombytes(
            descriptor_data[:len(descriptor_data) - len(descriptor_data) % itemsize]
        )
        passed_fd = descriptors[0]
        handoff_parent.close()
        handed = subprocess.run(
            [sys.executable, "-c", sender, str(passed_fd), str(high_gid),
             str(transfer_account.pw_uid)],
            pass_fds=(passed_fd,), check=False, capture_output=True, text=True,
        )
        os.close(passed_fd)
        passed_fd = -1
        assert handed.returncode == 0, handed.stderr
        assert json.loads(handed.stdout) == {
            "ok": False, "error_code": "COMMAND_NOT_ALLOWED",
        }
        assert server.broker.calls == []
    finally:
        handoff_parent.close()
        handoff_child.close()
        if passed_fd >= 0:
            os.close(passed_fd)
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)
        path.unlink(missing_ok=True)
        directory.rmdir()


@pytest.mark.skipif(os.geteuid() != 0, reason="requires root to exercise kernel UIDs/GIDs")
def test_same_uid_without_transfer_group_is_rejected_by_handler() -> None:
    account = pwd.getpwnam("nobody")
    high_gid = 3_000_000_000
    directory = Path(tempfile.mkdtemp(prefix="kiber-broker-same-uid-"))
    directory.chmod(0o711)
    server, thread, path = _running_server(
        directory, client_uids=frozenset(), transfer_uid=account.pw_uid,
        transfer_gid=high_gid,
    )
    script = r"""
import json, os, socket, sys
os.setgroups([]); os.setgid(int(sys.argv[2])); os.setuid(int(sys.argv[3]))
conn = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM); conn.connect(sys.argv[1])
conn.sendall(json.dumps(["project-list"]).encode() + bytes([10]))
print(conn.makefile("rb").readline().decode(), end="")
"""
    try:
        result = subprocess.run(
            [sys.executable, "-c", script, str(path), str(account.pw_gid), str(account.pw_uid)],
            check=False, capture_output=True, text=True,
        )
        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout) == {
            "ok": False, "error_code": "PEER_NOT_ALLOWED",
        }
        assert server.broker.calls == []
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)
        path.unlink(missing_ok=True)
        directory.rmdir()


@pytest.mark.skipif(
    os.geteuid() != 0 or not shutil.which("systemd-run")
    or os.environ.get("KIBER_BROKER_SYSTEMD_TEST") != "1",
    reason="requires disposable systemd and test service accounts",
)
def test_systemd_uid_gid_pair_keeps_transfer_rpc_restricted() -> None:
    client_user = os.environ["KIBER_BROKER_TEST_CLIENT_USER"]
    transfer_user = os.environ["KIBER_BROKER_TEST_TRANSFER_USER"]
    client_group = os.environ["KIBER_BROKER_TEST_CLIENT_GROUP"]
    transfer_group = os.environ["KIBER_BROKER_TEST_TRANSFER_GROUP"]
    telegram_group = os.environ["KIBER_BROKER_TEST_TELEGRAM_GROUP"]
    client_account = pwd.getpwnam(client_user)
    transfer_account = pwd.getpwnam(transfer_user)
    client_gid = grp.getgrnam(client_group).gr_gid
    transfer_gid = grp.getgrnam(transfer_group).gr_gid
    telegram_gid = grp.getgrnam(telegram_group).gr_gid
    assert client_gid == client_account.pw_gid == transfer_account.pw_gid
    assert transfer_gid not in os.getgrouplist(transfer_user, transfer_account.pw_gid)
    assert telegram_gid not in os.getgrouplist(transfer_user, transfer_account.pw_gid)
    assert telegram_gid != transfer_gid
    root = Path(tempfile.mkdtemp(prefix="kiber-systemd-broker-"))
    root.chmod(0o711)
    server, thread, path = _running_server(
        root, client_uids=frozenset({client_account.pw_uid}),
        transfer_uid=transfer_account.pw_uid,
        transfer_gid=transfer_gid,
        telegram_transfer_uid=transfer_account.pw_uid,
        telegram_transfer_gid=telegram_gid,
    )
    client_script = r"""
import json, socket, sys
sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM); sock.connect(sys.argv[1])
sock.sendall(json.dumps(json.loads(sys.argv[2])).encode() + bytes([10]))
data = bytearray()
while not data.endswith(bytes([10])):
 part = sock.recv(4096)
 if not part: break
 data.extend(part)
print(data.decode(), end="")
"""

    def invoke(name: str, user: str, group: str, command: list[str]) -> dict:
        unit = f"kiber-broker-auth-{name}-{uuid.uuid4().hex[:8]}"
        result = subprocess.run(
            ["systemd-run", "--quiet", "--wait", "--pipe", "--collect",
             f"--unit={unit}", f"--property=User={user}", f"--property=Group={group}",
             sys.executable, "-c", client_script, str(path), json.dumps(command)],
            check=False, capture_output=True, text=True, timeout=20,
        )
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)

    try:
        assert invoke("client", client_user, client_group, ["project-list"]) == {
            "ok": True, "authorized": True,
        }
        assert invoke("transfer-denied", transfer_user, transfer_group, ["project-list"]) == {
            "ok": False, "error_code": "COMMAND_NOT_ALLOWED",
        }
        assert invoke(
            "transfer-authorize", transfer_user, transfer_group,
            ["document-upload-authorize", "research", "document:sample"],
        ) == {"ok": True, "authorized": True}
        assert invoke(
            "telegram-transfer-list", transfer_user, telegram_group, ["project-list"],
        ) == {"ok": True, "authorized": True}
        assert invoke(
            "telegram-transfer-register", transfer_user, telegram_group,
            ["source-add", "telegram:-7:topic:1", "research"],
        ) == {"ok": True, "authorized": True}
        assert invoke(
            "telegram-transfer-denied-doc-auth", transfer_user, telegram_group,
            ["document-upload-authorize", "research", "document:sample"],
        ) == {"ok": False, "error_code": "COMMAND_NOT_ALLOWED"}
        assert server.broker.calls == [
            "project-list", "document-upload-authorize", "project-list", "source-add",
        ]
        assert invoke("shared-uid-other-gid", transfer_user, client_group, ["project-list"]) == {
            "ok": False, "error_code": "PEER_NOT_ALLOWED",
        }
        gid_probe = subprocess.run(
            ["systemd-run", "--quiet", "--wait", "--pipe", "--collect",
             f"--unit=kiber-broker-gid-switch-{uuid.uuid4().hex[:8]}",
             f"--property=User={transfer_user}", f"--property=Group={client_group}",
             "--property=NoNewPrivileges=yes", sys.executable, "-c",
             "import os,sys\ntry: os.setgid(int(sys.argv[1]))\n"
             "except PermissionError: print('DENIED')\nelse: print('ALLOWED')\n",
             str(transfer_gid)],
            check=False, capture_output=True, text=True, timeout=20,
        )
        assert gid_probe.returncode == 0, gid_probe.stderr
        assert gid_probe.stdout.strip() == "DENIED"
        outsider = pwd.getpwnam("nobody")
        assert invoke(
            "outsider", "nobody", grp.getgrgid(outsider.pw_gid).gr_name,
            ["project-list"],
        ) == {
            "ok": False, "error_code": "PEER_NOT_ALLOWED",
        }
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)
        path.unlink(missing_ok=True)
        root.rmdir()
