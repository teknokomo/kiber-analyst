from __future__ import annotations

import array
import json
import os
import socket
import stat
import sys
import threading
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from kiber_analyst import document_sandbox_service as service


def _config(root: Path, *, worker_executable: Path | None = None) -> service.SandboxConfig:
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    for name in ("document-uploads", "document-store", "document-work"):
        path = root / name
        path.mkdir(mode=0o700, exist_ok=True)
        path.chmod(0o700)
    return service.SandboxConfig(
        service_uid=os.getuid(), worker_uid=os.getuid(),
        worker_socket_gid=10001, service_cgroup="/test.service",
        worker_executable=worker_executable or Path(os.readlink("/proc/self/exe")),
        python_executable=Path(sys.executable).resolve(),
        worker_script=Path(__file__).resolve(), site_dir=Path(__file__).resolve().parent,
        data_root=root.resolve(), apparmor_profile="kiber-analyst-document-sandbox",
    )


def _request(source: Path, output: Path, digest: str, size: int) -> dict[str, object]:
    return {
        "mode": "extract", "source": str(source), "format": ".txt", "output": str(output),
        "expected_sha256": digest, "expected_size_bytes": size, "max_file_bytes": 1000,
    }


def _send_request(
    client: socket.socket, payload: bytes, descriptors: list[int] | None = None,
) -> None:
    challenge = client.recv(len(service.IDENTITY_CHALLENGE) + 1)
    assert challenge == service.IDENTITY_CHALLENGE
    ancillary = []
    if descriptors:
        ancillary.append((
            socket.SOL_SOCKET, socket.SCM_RIGHTS,
            array.array("i", descriptors).tobytes(),
        ))
    sent = client.sendmsg([payload], ancillary)
    assert sent == len(payload)


def test_peer_supplementary_groups_come_from_kernel_socket_metadata() -> None:
    receiver, sender = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    try:
        assert set(service._peer_supplementary_groups(receiver)) == set(os.getgroups())
    finally:
        receiver.close()
        sender.close()


def test_peer_supplementary_groups_fail_closed_on_unavailable_or_truncated_metadata() -> None:
    class FakeSocket:
        def __init__(self, raw: bytes | None = None, error: OSError | None = None) -> None:
            self.raw = raw
            self.error = error

        def getsockopt(self, _level: int, _option: int, _size: int) -> bytes:
            if self.error is not None:
                raise self.error
            assert self.raw is not None
            return self.raw

    with pytest.raises(service._IdentityUnavailable):
        service._peer_supplementary_groups(FakeSocket(error=OSError("unsupported")))  # type: ignore[arg-type]
    with pytest.raises(service._IdentityUnavailable):
        service._peer_supplementary_groups(FakeSocket(raw=b"\x01"))  # type: ignore[arg-type]
    with pytest.raises(service._IdentityUnavailable):
        service._peer_supplementary_groups(
            FakeSocket(raw=b"\0" * service.MAX_PEER_GROUPS_BYTES),  # type: ignore[arg-type]
        )


def test_peer_supplementary_groups_decode_unsigned_gid_values() -> None:
    import struct

    class FakeSocket:
        def getsockopt(self, _level: int, _option: int, _size: int) -> bytes:
            return struct.pack("I", 0xFFFFFFFF)

    assert service._peer_supplementary_groups(FakeSocket()) == (0xFFFFFFFF,)  # type: ignore[arg-type]


def test_kernel_credentials_decode_unsigned_uid_and_gid() -> None:
    import struct

    class FakeSocket:
        def getsockopt(self, _level: int, _option: int, _size: int) -> bytes:
            return struct.pack("iII", 123, 0x80000000, 0xFFFFFFFF)

    assert service._kernel_credentials(FakeSocket()) == (123, 0x80000000, 0xFFFFFFFF)  # type: ignore[arg-type]


def test_message_credentials_decode_unsigned_uid_and_gid() -> None:
    import struct

    class FakeSocket:
        def recvmsg(self, _size: int, _ancillary_size: int, _flags: int):
            credentials = struct.pack("iII", 123, 0x80000000, 0xFFFFFFFF)
            return (
                b'{"mode":"probe"}',
                [(socket.SOL_SOCKET, service.SCM_CREDENTIALS, credentials)],
                0,
                None,
            )

    packet = service._read_packet(FakeSocket())  # type: ignore[arg-type]
    assert packet.credentials == (123, 0x80000000, 0xFFFFFFFF)


def test_worker_socket_group_must_be_unit_scoped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        service.pwd, "getpwuid",
        lambda _uid: SimpleNamespace(pw_name="kiber-worker", pw_gid=2000),
    )
    monkeypatch.setattr(service.grp, "getgrgid", lambda _gid: object())
    monkeypatch.setattr(service.os, "getgrouplist", lambda _name, primary: [primary, 3000])

    service._validate_worker_socket_group(1000, 4000)
    with pytest.raises(service._ConfigValidationError) as exc_info:
        service._validate_worker_socket_group(1000, 3000)
    assert exc_info.value.diagnostic_code == "SANDBOX_CONFIG_WORKER_SOCKET_GROUP_INVALID"
    with pytest.raises(service._ConfigValidationError) as exc_info:
        service._validate_worker_socket_group(1000, 2000)
    assert exc_info.value.diagnostic_code == "SANDBOX_CONFIG_WORKER_SOCKET_GROUP_INVALID"

    monkeypatch.setattr(
        service.os, "getgrouplist",
        lambda _name, _primary: (_ for _ in ()).throw(OSError("NSS unavailable")),
    )
    with pytest.raises(service._ConfigValidationError) as exc_info:
        service._validate_worker_socket_group(1000, 4000)
    assert exc_info.value.diagnostic_code == "SANDBOX_CONFIG_WORKER_SOCKET_GROUP_INVALID"

    monkeypatch.setattr(service.grp, "getgrgid", lambda _gid: (_ for _ in ()).throw(KeyError()))
    with pytest.raises(service._ConfigValidationError) as exc_info:
        service._validate_worker_socket_group(1000, 4000)
    assert exc_info.value.diagnostic_code == "SANDBOX_CONFIG_WORKER_SOCKET_GROUP_INVALID"


def test_service_accepts_fixed_read_only_fd_request_over_seqpacket(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import hashlib

    from kiber_analyst.document_extract import _extract_document_local

    root = tmp_path / "data"
    config = _config(root)
    source = root / "document-uploads" / "input.txt"
    source.write_text("sandbox request", encoding="utf-8")
    source.chmod(0o600)
    output_dir = root / "document-work" / "job"
    output_dir.mkdir(mode=0o700)
    output = output_dir / "segments.jsonl"
    source_fd = os.open(source, os.O_RDONLY | os.O_CLOEXEC)
    try:
        digest = hashlib.sha256(source.read_bytes()).hexdigest()
        request = _request(source, output, digest, source.stat().st_size)
        parsed, passed_fd = service._validate_request(
            json.dumps(request).encode(), [source_fd], config,
        )
        assert passed_fd == source_fd
        assert parsed["source"].endswith(".txt")
        assert parsed["source_path"] == str(source)
        assert "worker_script" not in parsed and "python_executable" not in parsed

        def parse_locally(request_value: dict[str, object], descriptor: int | None, _config):
            report = _extract_document_local(
                Path(str(request_value["source"])), Path(str(request_value["output"])),
                expected_sha256=request_value["expected_sha256"],
                expected_size_bytes=request_value["expected_size_bytes"],
                max_file_bytes=request_value["max_file_bytes"], source_fd=descriptor,
            )
            artifact = output.read_bytes()
            report["artifact_sha256"] = hashlib.sha256(artifact).hexdigest()
            report["artifact_size_bytes"] = len(artifact)
            return json.dumps({"ok": True, "report": report}).encode()

        monkeypatch.setattr(service, "_run_parser", parse_locally)
        monkeypatch.setattr(
            service, "_peer_supplementary_groups",
            lambda _connection: (config.worker_socket_gid,),
        )
        original_readlink = os.readlink

        def deny_peer_executable(path, *args, **kwargs):
            if str(path).startswith("/proc/") and str(path).endswith("/exe"):
                raise PermissionError("synthetic proc executable denial")
            return original_readlink(path, *args, **kwargs)

        monkeypatch.setattr(service.os, "readlink", deny_peer_executable)
        monkeypatch.setattr(
            service.os, "pidfd_open",
            lambda *_args, **_kwargs: (_ for _ in ()).throw(
                AssertionError("authorization must use kernel-bound socket pidfds")
            ),
            raising=False,
        )
        server_connection, client = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        thread = threading.Thread(
            target=service.serve_connection, args=(server_connection, config),
        )
        thread.start()
        # socketpair credentials refer to the current same-UID process, which is
        # the configured worker identity in this isolated unit test.
        _send_request(client, json.dumps(request, separators=(",", ":")).encode(), [source_fd])
        response = json.loads(client.recv(64 * 1024))
        client.close()
        thread.join(timeout=5)
        assert not thread.is_alive()
        assert response["ok"] is True
        assert output.exists()
        assert response["report"]["source_sha256"] == digest
    finally:
        os.close(source_fd)


def test_same_uid_process_without_worker_socket_group_is_denied(
    tmp_path: Path, capfd: pytest.CaptureFixture[str],
) -> None:
    import subprocess

    existing_groups = {*os.getgroups(), os.getgid()}
    worker_socket_gid = max(existing_groups) + 1
    config = replace(_config(tmp_path / "data"), worker_socket_gid=worker_socket_gid)
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    path = tmp_path / "denied.sock"
    listener.bind(str(path))
    listener.listen(1)
    listener.settimeout(5)
    def run_server() -> None:
        connection, _ = listener.accept()
        service.serve_connection(connection, config)

    thread = threading.Thread(target=run_server)
    thread.start()
    child_code = (
        "import socket,sys; s=socket.socket(socket.AF_UNIX,socket.SOCK_SEQPACKET); "
        "s.connect(sys.argv[1]); "
        "assert s.recv(len(b'KIBER-DOCUMENT-SANDBOX/1')+1)==b'KIBER-DOCUMENT-SANDBOX/1'; "
        "s.send(b'{\\\"mode\\\":\\\"probe\\\"}'); "
        "print(s.recv(4096).decode()); s.close()"
    )
    result = subprocess.run(
        [sys.executable, "-c", child_code, str(path)],
        check=False, capture_output=True, text=True, timeout=10,
    )
    thread.join(timeout=5)
    listener.close()
    assert not thread.is_alive()
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == {"ok": False, "code": "SANDBOX_CALLER_DENIED"}
    assert "SANDBOX_CALLER_DENIED_WORKER_SOCKET_GROUP_MISSING" in capfd.readouterr().err


def test_packet_sent_before_service_identity_challenge_is_rejected(
    tmp_path: Path,
) -> None:
    config = _config(tmp_path / "data")
    server_connection, client = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    # Model a client that writes immediately after connect, before the activated
    # service can enable SO_PASSCRED/SO_PASSPIDFD on the accepted socket.
    client.send(b'{"mode":"probe"}')
    thread = threading.Thread(
        target=service.serve_connection, args=(server_connection, config),
    )
    thread.start()
    assert client.recv(len(service.IDENTITY_CHALLENGE) + 1) == service.IDENTITY_CHALLENGE
    response = json.loads(client.recv(1024))
    client.close()
    thread.join(timeout=5)
    assert not thread.is_alive()
    assert response == {"ok": False, "code": "SANDBOX_CALLER_DENIED"}


def test_connected_socket_passed_to_child_is_rejected_for_actual_sender(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import subprocess

    config = _config(tmp_path / "data")
    monkeypatch.setattr(
        service, "_peer_supplementary_groups",
        lambda _connection: (config.worker_socket_gid,),
    )
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    path = tmp_path / "passed.sock"
    listener.bind(str(path))
    listener.listen(1)
    listener.settimeout(5)
    server_thread = threading.Thread(
        target=lambda: service.serve_connection(listener.accept()[0], config),
    )
    server_thread.start()
    client = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    client.connect(str(path))
    assert client.recv(len(service.IDENTITY_CHALLENGE) + 1) == service.IDENTITY_CHALLENGE
    child_code = (
        "import socket,sys; s=socket.socket(fileno=int(sys.argv[1])); "
        "s.send(b'{\\\"mode\\\":\\\"probe\\\"}'); print(s.recv(4096).decode()); s.close()"
    )
    result = subprocess.run(
        [sys.executable, "-c", child_code, str(client.fileno())],
        pass_fds=(client.fileno(),), check=False, capture_output=True, text=True, timeout=10,
    )
    client.close()
    listener.close()
    server_thread.join(timeout=5)
    assert not server_thread.is_alive()
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == {"ok": False, "code": "SANDBOX_CALLER_DENIED"}


def test_socket_created_by_child_and_passed_to_parent_is_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import subprocess

    config = _config(tmp_path / "data")
    monkeypatch.setattr(
        service, "_peer_supplementary_groups",
        lambda _connection: (config.worker_socket_gid,),
    )
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    path = tmp_path / "reverse-passed.sock"
    listener.bind(str(path))
    listener.listen(1)
    listener.settimeout(5)
    server_thread = threading.Thread(
        target=lambda: service.serve_connection(listener.accept()[0], config),
    )
    server_thread.start()
    parent_control, child_control = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    child_code = (
        "import array,socket,sys; control=socket.socket(fileno=int(sys.argv[1])); "
        "client=socket.socket(socket.AF_UNIX,socket.SOCK_SEQPACKET); client.connect(sys.argv[2]); "
        "assert client.recv(len(b'KIBER-DOCUMENT-SANDBOX/1')+1)==b'KIBER-DOCUMENT-SANDBOX/1'; "
        "control.sendmsg([b'F'],[(socket.SOL_SOCKET,socket.SCM_RIGHTS,"
        "array.array('i',[client.fileno()]).tobytes())]); "
        "control.recv(1); client.close(); control.close()"
    )
    child = subprocess.Popen(
        [sys.executable, "-c", child_code, str(child_control.fileno()), str(path)],
        pass_fds=(child_control.fileno(),), stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    child_control.close()
    try:
        payload, ancillary, flags, _ = parent_control.recvmsg(
            1, socket.CMSG_SPACE(array.array("i").itemsize),
        )
        assert payload == b"F" and not flags
        descriptors = array.array("i")
        for level, kind, data in ancillary:
            if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
                usable = len(data) - len(data) % descriptors.itemsize
                descriptors.frombytes(data[:usable])
        assert len(descriptors) == 1
        client = socket.socket(fileno=descriptors[0])
        assert client.send(b'{"mode":"probe"}') == len(b'{"mode":"probe"}')
        response = json.loads(client.recv(4096))
        client.close()
        assert response == {"ok": False, "code": "SANDBOX_CALLER_DENIED"}
    finally:
        parent_control.send(b"X")
        parent_control.close()
        child.wait(timeout=5)
        listener.close()
        server_thread.join(timeout=5)
    assert child.returncode == 0
    assert not server_thread.is_alive()


def test_closed_peer_pidfd_rejects_queued_request_after_sender_exit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import subprocess

    config = _config(tmp_path / "data")
    monkeypatch.setattr(
        service, "_peer_supplementary_groups",
        lambda _connection: (config.worker_socket_gid,),
    )
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    path = tmp_path / "exited.sock"
    listener.bind(str(path))
    listener.listen(1)
    listener.settimeout(5)
    packet_read = threading.Event()
    release_auth = threading.Event()
    original_read_packet = service._read_packet
    checked: list[tuple[str | None, bool, bool]] = []

    def delay_after_receive(connection):
        packet = original_read_packet(connection)
        packet_read.set()
        if not release_auth.wait(5):
            service._close_fds(packet.owned_descriptors)
            raise AssertionError("authorization wait expired")
        return packet

    original_peer_denial = service._peer_authorization_denial

    def capture_auth_denial(
        connected, connected_pidfd, connected_groups, sender, sender_pidfd, current_config,
    ):
        reason = original_peer_denial(
            connected, connected_pidfd, connected_groups, sender, sender_pidfd, current_config,
        )
        checked.append((
            reason,
            service._pidfd_alive(connected_pidfd),
            service._pidfd_alive(sender_pidfd) if sender_pidfd is not None else False,
        ))
        return reason

    monkeypatch.setattr(service, "_read_packet", delay_after_receive)
    monkeypatch.setattr(service, "_peer_authorization_denial", capture_auth_denial)
    server_thread = threading.Thread(
        target=lambda: service.serve_connection(listener.accept()[0], config),
    )
    server_thread.start()
    child_code = (
        "import socket,sys; s=socket.socket(socket.AF_UNIX,socket.SOCK_SEQPACKET); "
        "s.connect(sys.argv[1]); "
        "assert s.recv(len(b'KIBER-DOCUMENT-SANDBOX/1')+1)==b'KIBER-DOCUMENT-SANDBOX/1'; "
        "s.send(b'{\\\"mode\\\":\\\"probe\\\"}'); print('sent',flush=True); s.close()"
    )
    child = subprocess.Popen(
        [sys.executable, "-c", child_code, str(path)],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        assert packet_read.wait(5), "server did not receive the queued request"
        stdout, stderr = child.communicate(timeout=5)
        assert child.returncode == 0, stderr
        assert stdout.strip() == "sent"
    finally:
        release_auth.set()
        listener.close()
        server_thread.join(timeout=5)
    assert not server_thread.is_alive()
    assert len(checked) == 1
    assert checked[0][0] == "CALLER_EXITED"
    assert checked[0][1:] == (False, False), "pidfds for the exited sender must be readable"


def test_pidfd_socket_features_fail_closed_when_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(service, "pidfd_socket_abi_available", lambda: False)
    with pytest.raises(RuntimeError, match="SANDBOX_STARTUP_CHECK_FAILED"):
        service._peer_identity_startup_self_test()


def test_dead_pidfd_cannot_become_authorized_by_numeric_pid_reuse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import subprocess

    if not hasattr(os, "pidfd_open"):
        pytest.skip("pidfd_open is unavailable on this test kernel")
    child = subprocess.Popen(["/bin/true"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    pidfd = os.pidfd_open(child.pid, 0)
    try:
        child.wait(timeout=5)
        config = replace(_config(tmp_path / "data"), worker_uid=os.getuid())
        # Even if this numeric PID is later reused, this original pidfd is bound
        # to the exited process and poll marks it dead.
        credentials = (child.pid, os.getuid(), os.getgid())
        assert service._peer_allowed(
            credentials, pidfd, (config.worker_socket_gid,), credentials, pidfd, config,
        ) is False
    finally:
        os.close(pidfd)


def test_pidfd_socket_features_pass_the_startup_contract() -> None:
    if not service.pidfd_socket_abi_available():
        pytest.skip("host architecture has no supported Linux pidfd socket ABI")
    service._peer_identity_startup_self_test()


def test_identity_socket_option_failure_is_fail_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    class UnsupportedSocket:
        @staticmethod
        def setsockopt(_level: int, _option: int, _value: int) -> None:
            raise OSError("option unavailable")

    monkeypatch.setattr(service, "pidfd_socket_abi_available", lambda: True)
    with pytest.raises(service._IdentityUnavailable):
        service._enable_message_identity(UnsupportedSocket())  # type: ignore[arg-type]


def test_public_client_waits_for_identity_challenge_before_sending(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from kiber_analyst import document_sandbox as client_api

    path = tmp_path / "client.sock"
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    listener.bind(str(path))
    listener.listen(1)
    observed: list[bytes] = []
    early_requests: list[bytes] = []
    failures: list[BaseException] = []

    def run_server() -> None:
        try:
            connection, _ = listener.accept()
            with connection:
                connection.settimeout(0.5)
                try:
                    early_request = connection.recv(service.MAX_REQUEST_BYTES + 1)
                except TimeoutError:
                    early_request = b""
                if early_request:
                    early_requests.append(early_request)
                connection.send(service.IDENTITY_CHALLENGE)
                if early_request:
                    connection.send(json.dumps({"ok": True, "report": {"status": "accepted"}}).encode())
                    return
                connection.settimeout(5)
                observed.append(connection.recv(service.MAX_REQUEST_BYTES + 1))
                connection.send(json.dumps({"ok": True, "report": {"status": "accepted"}}).encode())
        except BaseException as exc:
            failures.append(exc)
        finally:
            listener.close()

    monkeypatch.setattr(client_api, "_SANDBOX_SOCKET", path)
    monkeypatch.setattr(client_api, "_check_service_socket", lambda _path: None)
    thread = threading.Thread(target=run_server)
    thread.start()
    result = client_api._call_sandbox_service({"mode": "probe"})
    thread.join(timeout=5)
    assert not thread.is_alive()
    assert failures == []
    assert early_requests == []
    assert observed == [b'{"mode":"probe"}']
    assert result == {"status": "accepted"}


@pytest.mark.parametrize("code", [[], {}])
def test_public_client_rejects_non_string_early_error_code(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, code: object,
) -> None:
    from kiber_analyst import document_sandbox as client_api

    path = tmp_path / "bad-early-code.sock"
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    listener.bind(str(path))
    listener.listen(1)

    def run_server() -> None:
        connection, _ = listener.accept()
        with connection:
            connection.send(json.dumps({"ok": False, "code": code}).encode())
        listener.close()

    monkeypatch.setattr(client_api, "_SANDBOX_SOCKET", path)
    monkeypatch.setattr(client_api, "_check_service_socket", lambda _path: None)
    thread = threading.Thread(target=run_server)
    thread.start()
    with pytest.raises(client_api.DocumentSandboxError) as error:
        client_api._call_sandbox_service({"mode": "probe"})
    thread.join(timeout=5)
    assert not thread.is_alive()
    assert error.value.code == "SANDBOX_UNAVAILABLE"


def test_public_client_safely_rejects_recursive_early_json(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from kiber_analyst import document_sandbox as client_api

    path = tmp_path / "recursive-early-json.sock"
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    listener.bind(str(path))
    listener.listen(1)
    malformed = b"[" * 1500 + b"0" + b"]" * 1500

    def run_server() -> None:
        connection, _ = listener.accept()
        with connection:
            connection.send(malformed)
        listener.close()

    monkeypatch.setattr(client_api, "_SANDBOX_SOCKET", path)
    monkeypatch.setattr(client_api, "_check_service_socket", lambda _path: None)
    thread = threading.Thread(target=run_server)
    thread.start()
    with pytest.raises(client_api.DocumentSandboxError) as error:
        client_api._call_sandbox_service({"mode": "probe"})
    thread.join(timeout=5)
    assert not thread.is_alive()
    assert error.value.code == "SANDBOX_UNAVAILABLE"


def test_public_client_fails_closed_on_missing_identity_challenge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from kiber_analyst import document_sandbox as client_api

    path = tmp_path / "old.sock"
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    listener.bind(str(path))
    listener.listen(1)
    observed: list[bytes] = []

    def run_server() -> None:
        connection, _ = listener.accept()
        with connection:
            connection.send(b'{"ok":false,"code":"SANDBOX_UNAVAILABLE"}')
            observed.append(connection.recv(1024))
        listener.close()

    monkeypatch.setattr(client_api, "_SANDBOX_SOCKET", path)
    monkeypatch.setattr(client_api, "_check_service_socket", lambda _path: None)
    thread = threading.Thread(target=run_server)
    thread.start()
    with pytest.raises(client_api.DocumentSandboxError) as error:
        client_api._call_sandbox_service({"mode": "probe"})
    thread.join(timeout=5)
    assert not thread.is_alive()
    assert error.value.code == "SANDBOX_UNAVAILABLE"
    assert observed == [b""]


def test_sender_cannot_spoof_another_process_with_scm_credentials(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import errno
    import struct

    config = _config(tmp_path / "data")
    server_connection, client = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    parsed: list[object] = []
    original_validate = service._validate_request

    def record_validation(*args, **kwargs):
        parsed.append(True)
        return original_validate(*args, **kwargs)

    monkeypatch.setattr(service, "_validate_request", record_validation)
    thread = threading.Thread(
        target=service.serve_connection, args=(server_connection, config),
    )
    thread.start()
    try:
        assert client.recv(len(service.IDENTITY_CHALLENGE) + 1) == service.IDENTITY_CHALLENGE
        forged = struct.pack("iII", os.getpid() + 100000, os.getuid(), os.getgid())
        with pytest.raises(OSError) as error:
            client.sendmsg(
                [b'{"mode":"probe"}'],
                [(socket.SOL_SOCKET, service.SCM_CREDENTIALS, forged)],
            )
        assert error.value.errno == errno.EPERM
    finally:
        client.close()
        thread.join(timeout=5)
    assert not thread.is_alive()
    assert parsed == []


def test_socket_request_with_extra_rights_closes_every_received_fd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = _config(tmp_path / "data")
    server_connection, client = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    received: list[int] = []
    close_fds = service._close_fds

    def track_close(descriptors: list[int]) -> None:
        received.extend(descriptors)
        close_fds(descriptors)

    monkeypatch.setattr(service, "_close_fds", track_close)
    monkeypatch.setattr(
        service, "_peer_supplementary_groups",
        lambda _connection: (config.worker_socket_gid,),
    )
    one_r, one_w = os.pipe()
    two_r, two_w = os.pipe()
    thread = threading.Thread(
        target=service.serve_connection, args=(server_connection, config),
    )
    thread.start()
    _send_request(client, b'{"mode":"probe"}', [one_r, two_r])
    response = json.loads(client.recv(1024))
    client.close()
    thread.join(timeout=5)
    for descriptor in (one_r, one_w, two_r, two_w):
        os.close(descriptor)

    assert not thread.is_alive()
    assert response == {"ok": False, "code": "SANDBOX_REQUEST_INVALID"}
    # Two passed descriptors plus the per-message and connect-time pidfds.
    assert len(received) == 4
    for descriptor in received:
        with pytest.raises(OSError):
            os.fstat(descriptor)


def test_direct_service_invocation_fails_even_with_forged_activation_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = _config(tmp_path / "data")
    monkeypatch.setattr(service, "_read_config", lambda: config)
    monkeypatch.setattr(service, "_service_allowed", lambda _config: False)
    monkeypatch.setattr(sys, "argv", ["document_sandbox_service.py"])
    monkeypatch.setenv("LISTEN_PID", str(os.getpid()))
    monkeypatch.setenv("LISTEN_FDS", "1")

    assert service.main() == 1


def test_service_loads_protocol_module_under_systemd_isolated_python() -> None:
    import subprocess

    script = Path(__file__).parents[1] / "src/kiber_analyst/document_sandbox_service.py"
    code = (
        "import runpy,sys; ns=runpy.run_path(sys.argv[1], run_name='sandbox_service_test'); "
        "assert ns['IDENTITY_CHALLENGE']==b'KIBER-DOCUMENT-SANDBOX/1'"
    )
    result = subprocess.run(
        [sys.executable, "-I", "-S", "-c", code, str(script)],
        check=False, capture_output=True, text=True, timeout=10,
    )
    assert result.returncode == 0, result.stderr


def test_service_rejects_path_command_and_extra_fd_substitution(tmp_path: Path) -> None:
    import hashlib

    root = tmp_path / "data"
    config = _config(root)
    source = root / "document-uploads" / "source.txt"
    source.write_text("input", encoding="utf-8")
    source.chmod(0o600)
    output_dir = root / "document-work" / "job"
    output_dir.mkdir(mode=0o700)
    output = output_dir / "out.jsonl"
    read_fd = os.open(source, os.O_RDONLY | os.O_CLOEXEC)
    extra_fd = os.open(source, os.O_RDONLY | os.O_CLOEXEC)
    try:
        digest = hashlib.sha256(source.read_bytes()).hexdigest()
        request = _request(source, output, digest, source.stat().st_size)
        request["source"] = str(source)
        request["python_executable"] = "/bin/sh"
        with pytest.raises(ValueError, match="SANDBOX_REQUEST_INVALID"):
            service._validate_request(json.dumps(request).encode(), [read_fd], config)
        del request["python_executable"]
        request["source"] = str(root / "document-uploads" / ".." / "outside.txt")
        with pytest.raises(ValueError, match="SANDBOX_REQUEST_INVALID"):
            service._validate_request(json.dumps(request).encode(), [read_fd], config)
        request["source"] = str(source)
        request["output"] = str(root / "document-work" / ".." / "outside.txt")
        with pytest.raises(ValueError, match="SANDBOX_REQUEST_INVALID"):
            service._validate_request(json.dumps(request).encode(), [read_fd], config)
        request["output"] = str(output)
        request.pop("source")
        with pytest.raises(ValueError, match="SANDBOX_REQUEST_INVALID"):
            service._validate_request(json.dumps(request).encode(), [read_fd, extra_fd], config)

        for probe_override in (
            {"mode": "probe", "signal_pid": os.getpid()},
            {"mode": "probe", "chmod_target": str(source)},
            {"mode": "probe", "signal_self": True},
        ):
            with pytest.raises(ValueError, match="SANDBOX_REQUEST_INVALID"):
                service._validate_request(json.dumps(probe_override).encode(), [], config)

        outside = root / "outside.txt"
        outside.write_text("outside", encoding="utf-8")
        link = root / "document-uploads" / "linked.txt"
        link.symlink_to(outside)
        request["source"] = str(link)
        request["output"] = str(output)
        with pytest.raises(ValueError, match="SANDBOX_REQUEST_INVALID"):
            service._validate_request(json.dumps(request).encode(), [read_fd], config)
    finally:
        os.close(read_fd)
        os.close(extra_fd)


def test_service_rejects_writable_and_hash_mismatched_descriptors(tmp_path: Path) -> None:
    import hashlib

    root = tmp_path / "data"
    config = _config(root)
    source = root / "document-uploads" / "source.txt"
    source.write_text("input", encoding="utf-8")
    source.chmod(0o600)
    output_dir = root / "document-work" / "job"
    output_dir.mkdir(mode=0o700)
    output = output_dir / "out.jsonl"
    alias_source = root / "document-uploads" / "alias.txt"
    alias_source.write_text("input", encoding="utf-8")
    alias_source.chmod(0o600)
    read_write_fd = os.open(source, os.O_RDWR | os.O_CLOEXEC)
    read_fd = os.open(source, os.O_RDONLY | os.O_CLOEXEC)
    alias_fd = os.open(alias_source, os.O_RDONLY | os.O_CLOEXEC)
    try:
        digest = hashlib.sha256(source.read_bytes()).hexdigest()
        request = _request(source, output, digest, source.stat().st_size)
        with pytest.raises(ValueError, match="UNSAFE_FILE"):
            service._validate_request(json.dumps(request).encode(), [read_write_fd], config)
        with pytest.raises(ValueError, match="UNSAFE_FILE"):
            service._validate_request(json.dumps(request).encode(), [alias_fd], config)
        request["expected_sha256"] = "0" * 64
        with pytest.raises(ValueError, match="HASH_MISMATCH"):
            service._validate_request(json.dumps(request).encode(), [read_fd], config)
    finally:
        os.close(read_write_fd)
        os.close(read_fd)
        os.close(alias_fd)


def test_service_rejects_oversize_before_hashing_descriptor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import hashlib

    root = tmp_path / "data"
    config = _config(root)
    source = root / "document-uploads" / "oversize.txt"
    source.write_bytes(b"five!")
    source.chmod(0o600)
    output_dir = root / "document-work" / "job"
    output_dir.mkdir(mode=0o700)
    output = output_dir / "out.jsonl"
    read_fd = os.open(source, os.O_RDONLY | os.O_CLOEXEC)
    request = _request(source, output, hashlib.sha256(b"five!").hexdigest(), 5)
    request["max_file_bytes"] = 4

    def hashing_is_a_bug(*_args, **_kwargs):
        raise AssertionError("oversized input must be rejected before reading bytes")

    monkeypatch.setattr(service, "_hash_descriptor", hashing_is_a_bug)
    try:
        with pytest.raises(ValueError, match="FILE_TOO_LARGE"):
            service._validate_request(json.dumps(request).encode(), [read_fd], config)
    finally:
        os.close(read_fd)


def test_service_detects_source_mutation_during_bounded_hash(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import hashlib

    root = tmp_path / "data"
    config = _config(root)
    source = root / "document-uploads" / "changing.txt"
    original = b"a" * (128 * 1024)
    source.write_bytes(original)
    source.chmod(0o600)
    output_dir = root / "document-work" / "job"
    output_dir.mkdir(mode=0o700)
    output = output_dir / "out.jsonl"
    read_fd = os.open(source, os.O_RDONLY | os.O_CLOEXEC)
    write_fd = os.open(source, os.O_WRONLY | os.O_CLOEXEC)
    request = _request(source, output, hashlib.sha256(original).hexdigest(), len(original))
    request["max_file_bytes"] = len(original)
    original_pread = os.pread
    changed = False

    def mutate_after_first_chunk(descriptor: int, count: int, offset: int) -> bytes:
        nonlocal changed
        chunk = original_pread(descriptor, count, offset)
        if descriptor == read_fd and offset == 0 and not changed:
            changed = True
            os.pwrite(write_fd, b"z", len(original) - 1)
            os.fsync(write_fd)
        return chunk

    monkeypatch.setattr(service.os, "pread", mutate_after_first_chunk)
    try:
        # Some disposable filesystems have coarse timestamp resolution, so a
        # concurrent mutation can be detected by the final digest comparison
        # instead of the fstat snapshot check.
        with pytest.raises(ValueError, match="SOURCE_CHANGED|HASH_MISMATCH"):
            service._validate_request(json.dumps(request).encode(), [read_fd], config)
        assert changed is True
    finally:
        os.close(read_fd)
        os.close(write_fd)


@pytest.mark.parametrize("mode", [[], {}])
def test_unhashable_json_mode_returns_safe_response_and_closes_received_fd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: object,
) -> None:
    config = _config(tmp_path / "data")
    server_connection, client = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    received: list[int] = []
    close_fds = service._close_fds

    def track_close(descriptors: list[int]) -> None:
        received.extend(descriptors)
        close_fds(descriptors)

    monkeypatch.setattr(service, "_close_fds", track_close)
    monkeypatch.setattr(
        service, "_peer_supplementary_groups",
        lambda _connection: (config.worker_socket_gid,),
    )
    read_fd, write_fd = os.pipe()
    thread = threading.Thread(target=service.serve_connection, args=(server_connection, config))
    thread.start()
    _send_request(client, json.dumps({"mode": mode}).encode(), [read_fd])
    response = json.loads(client.recv(1024))
    client.close()
    thread.join(timeout=5)
    os.close(read_fd)
    os.close(write_fd)

    assert not thread.is_alive()
    assert response == {"ok": False, "code": "SANDBOX_REQUEST_INVALID"}
    # The passed descriptor, per-message pidfd and connect-time pidfd.
    assert len(received) == 3
    with pytest.raises(OSError):
        os.fstat(received[0])


def test_truncated_rights_packet_closes_received_descriptors() -> None:
    read_fd, write_fd = os.pipe()
    rights = array.array("i", [read_fd]).tobytes()

    class TruncatedPacket:
        def recvmsg(self, *_args):
            return b"{}", [(socket.SOL_SOCKET, socket.SCM_RIGHTS, rights)], socket.MSG_CTRUNC, None

    try:
        with pytest.raises(ValueError, match="SANDBOX_REQUEST_INVALID"):
            service._read_packet(TruncatedPacket())  # type: ignore[arg-type]
        with pytest.raises(OSError):
            os.fstat(read_fd)
    finally:
        os.close(write_fd)


def test_parser_command_and_environment_are_fixed() -> None:
    config = service.SandboxConfig(
        service_uid=os.getuid(), worker_uid=os.getuid(), worker_socket_gid=10001,
        service_cgroup="/sandbox.service", worker_executable=Path("/usr/bin/python3.12"),
        python_executable=Path("/usr/bin/python3.12"), worker_script=Path("/fixed/worker.py"),
        site_dir=Path("/fixed/site-packages"), data_root=Path("/var/lib/kiber-analyst"),
        apparmor_profile="kiber-analyst-document-sandbox",
    )
    command = service._parser_command(config)

    assert command == [
        "/usr/bin/unshare", "--user", "--map-root-user", "--pid", "--fork", "--net",
        "--kill-child", "--", "/usr/bin/python3.12", "-I", "-S", "/fixed/worker.py",
    ]
    environment = service._parser_environment()
    assert "PYTHONPATH" not in environment and "LD_PRELOAD" not in environment
    assert environment["PATH"] == "/usr/bin:/bin"


def test_parser_script_direct_invocation_fails_before_reading_request(tmp_path: Path) -> None:
    import subprocess

    script = Path(__file__).parents[1] / "src/kiber_analyst/document_extract_worker.py"
    output = tmp_path / "untrusted.jsonl"
    request = json.dumps({
        "mode": "extract", "source": str(tmp_path / "untrusted.txt"), "source_fd": 3,
        "output": str(output), "expected_sha256": "0" * 64,
        "expected_size_bytes": 1, "max_file_bytes": 100,
    }) + "\n"
    direct = subprocess.run(
        [sys.executable, "-I", "-S", str(script)], input=request,
        check=False, capture_output=True, text=True, timeout=10,
    )
    path_override = subprocess.run(
        [sys.executable, "-I", "-S", str(script), "--site-dir", "/tmp"],
        input=request, check=False, capture_output=True, text=True, timeout=10,
    )

    assert direct.returncode == 1
    assert json.loads(direct.stdout) == {"ok": False, "code": "SANDBOX_UNAVAILABLE"}
    assert path_override.returncode == 1
    assert json.loads(path_override.stdout) == {
        "ok": False, "code": "SANDBOX_REQUEST_INVALID",
    }
    assert not output.exists()


def test_config_reader_rejects_symlink_without_opening_target(tmp_path: Path) -> None:
    target = tmp_path / "target.json"
    target.write_text("{}", encoding="utf-8")
    symlink = tmp_path / "config.json"
    symlink.symlink_to(target)

    with pytest.raises(ValueError, match="SANDBOX_CONFIG_INVALID") as exc_info:
        service._read_config(symlink)
    assert getattr(exc_info.value, "diagnostic_code", None) == "SANDBOX_CONFIG_FILE_UNSAFE"


def test_configured_code_tree_rejects_mutable_files_and_symlinks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    site_dir = tmp_path / "site-packages"
    package_dir = site_dir / "kiber_analyst"
    package_dir.mkdir(parents=True)
    worker = package_dir / "document_extract_worker.py"
    worker.write_text("# fixed worker\n", encoding="utf-8")
    worker.chmod(0o444)
    site_dir.chmod(0o755)
    package_dir.chmod(0o755)

    assert service._root_owned_immutable_tree(site_dir, owner_uid=os.getuid())
    real_lstat = Path.lstat
    safe_parent_paths = set(worker.parents) - {package_dir}

    def lstat_with_root_owned_test_parents(path: Path):
        if path in safe_parent_paths:
            return SimpleNamespace(st_mode=stat.S_IFDIR | 0o755, st_uid=os.getuid(), st_nlink=1)
        return real_lstat(path)

    monkeypatch.setattr(Path, "lstat", lstat_with_root_owned_test_parents)
    assert service._root_owned_immutable_path_issue(worker, owner_uid=os.getuid()) is None

    package_dir.chmod(0o777)
    parent_issue = service._root_owned_immutable_path_issue(worker, owner_uid=os.getuid())
    assert parent_issue is not None and parent_issue[0] == "PARENT_MODE_UNSAFE"
    assert isinstance(parent_issue[1], int)
    package_dir.chmod(0o755)

    worker.chmod(0o664)
    assert service._root_owned_immutable_path_issue(worker, owner_uid=os.getuid()) == (
        "TARGET_MODE_UNSAFE", None,
    )
    assert not service._root_owned_immutable_tree(site_dir, owner_uid=os.getuid())
    worker.chmod(0o444)
    external = tmp_path / "external.py"
    external.write_text("# mutable external path\n", encoding="utf-8")
    linked = package_dir / "linked.py"
    linked.symlink_to(external)
    assert service._root_owned_immutable_path_issue(linked, owner_uid=os.getuid()) == (
        "TARGET_TYPE_UNSAFE", None,
    )
    assert not service._root_owned_immutable_tree(site_dir, owner_uid=os.getuid())


def _probe_report(namespace_ids: dict[str, str]) -> dict[str, object]:
    return {
        "pid": os.getpid() + 1000, "seccomp": 2, "socket_denied": True,
        "filesystem_denied": True, "signal_denied": True,
        "metadata_change_denied": True, "landlock_abi": 1,
        "namespace_ids": {name: f"child-{value}" for name, value in namespace_ids.items()},
        "memory_limit_bytes": 1024**3, "cpu_limit_seconds": 90,
        "file_limit_bytes": 528 * 1024 * 1024, "inherited_test_secret": False,
    }


def test_startup_self_test_checks_filters_and_synthetic_parse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import hashlib

    runtime_dir = tmp_path / "run"
    runtime_dir.mkdir(mode=0o700)
    runtime_dir.chmod(0o700)
    monkeypatch.setattr(service, "STARTUP_CHECK_DIR", runtime_dir)
    config_path = tmp_path / "document-sandbox.json"
    config_path.write_text("{}", encoding="utf-8")
    config_path.chmod(0o600)
    monkeypatch.setattr(service, "CONFIG_PATH", config_path)
    config = _config(tmp_path / "data")
    calls: list[dict[str, object]] = []

    def parser(request: dict[str, object], source_fd: int | None, _config) -> bytes:
        calls.append(request)
        if request["mode"] == "probe":
            target = Path(str(request["chmod_target"]))
            assert target.parent.parent == runtime_dir
            assert request["landlock_target"] == str(config_path)
            return json.dumps({"ok": True, "report": _probe_report({
                name: os.readlink(f"/proc/self/ns/{name}") for name in ("user", "pid", "net")
            })}).encode()
        assert source_fd is not None
        contents = os.pread(source_fd, 1024, 0)
        output = Path(str(request["output"]))
        artifact = (json.dumps({"text": contents.decode()}) + "\n").encode()
        output.write_bytes(artifact)
        output.chmod(0o600)
        report = {
            "status": "complete", "segment_count": 1,
            "source_size_bytes": len(contents),
            "source_sha256": hashlib.sha256(contents).hexdigest(),
            "artifact_sha256": hashlib.sha256(artifact).hexdigest(),
            "artifact_size_bytes": len(artifact),
        }
        return json.dumps({"ok": True, "report": report}).encode()

    monkeypatch.setattr(service, "_run_parser", parser)
    service._startup_self_test(config)

    assert [call["mode"] for call in calls] == ["probe", "extract"]
    assert calls[0]["signal_self"] is True
    assert calls[0]["chmod_target"].startswith(str(runtime_dir))
    assert calls[1]["source"] == "/kiber-sandbox-self-check.txt"
    assert calls[1]["max_file_bytes"] == 1024
    assert list(runtime_dir.iterdir()) == []


def test_startup_self_test_fails_closed_if_any_restriction_is_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    runtime_dir = tmp_path / "run"
    runtime_dir.mkdir(mode=0o700)
    runtime_dir.chmod(0o700)
    monkeypatch.setattr(service, "STARTUP_CHECK_DIR", runtime_dir)
    config_path = tmp_path / "document-sandbox.json"
    config_path.write_text("{}", encoding="utf-8")
    config_path.chmod(0o600)
    monkeypatch.setattr(service, "CONFIG_PATH", config_path)
    config = _config(tmp_path / "data")

    def parser(request: dict[str, object], _source_fd: int | None, _config) -> bytes:
        report = _probe_report({
            name: os.readlink(f"/proc/self/ns/{name}") for name in ("user", "pid", "net")
        })
        report["socket_denied"] = False
        return json.dumps({"ok": True, "report": report}).encode()

    monkeypatch.setattr(service, "_run_parser", parser)
    with pytest.raises(RuntimeError, match="SANDBOX_PROBE_FAILED"):
        service._startup_self_test(config)
    assert list(runtime_dir.iterdir()) == []


@pytest.mark.parametrize(
    ("startup_error", "expected_log"),
    [
        ("SANDBOX_PROBE_FAILED", "SANDBOX_PROBE_FAILED"),
        ("sensitive /private/path", "SANDBOX_STARTUP_CHECK_FAILED"),
    ],
)
def test_main_logs_only_fixed_startup_diagnostic_codes(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    startup_error: str, expected_log: str,
) -> None:
    class Listener:
        family = socket.AF_UNIX

        @staticmethod
        def getsockopt(_level: int, option: int) -> int:
            return socket.SOCK_SEQPACKET if option == socket.SO_TYPE else 1

    def fail_startup(_config: object) -> None:
        raise RuntimeError(startup_error)

    monkeypatch.setattr(service.sys, "argv", ["document_sandbox_service.py"])
    monkeypatch.setattr(service, "_read_config", lambda: object())
    monkeypatch.setattr(service, "_service_allowed", lambda _config: True)
    monkeypatch.setattr(service.socket, "socket", lambda **_kwargs: Listener())
    monkeypatch.setattr(service, "_peer_identity_startup_self_test", lambda: None)
    monkeypatch.setattr(service, "_startup_self_test", fail_startup)
    monkeypatch.setattr(
        service.os, "environ",
        {"LISTEN_PID": str(os.getpid()), "LISTEN_FDS": "1"},
    )

    assert service.main() == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err == expected_log + "\n"
    assert "/private/path" not in captured.err


def test_main_does_not_log_config_exception_details(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    def fail_config() -> object:
        raise ValueError("sensitive /private/config")

    monkeypatch.setattr(service.sys, "argv", ["document_sandbox_service.py"])
    monkeypatch.setattr(service, "_read_config", fail_config)

    assert service.main() == 1
    captured = capsys.readouterr()
    assert captured.err == "SANDBOX_CONFIG_INVALID\n"
    assert "/private/config" not in captured.err


def test_main_logs_only_allowlisted_config_diagnostic(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    def fail_config() -> object:
        error = service._ConfigValidationError(
            "SANDBOX_CONFIG_SITE_DIR_PARENT_MODE_UNSAFE", diagnostic_index=4,
        )
        error.args = ("private path /opt/private/code",)
        raise error

    monkeypatch.setattr(service.sys, "argv", ["document_sandbox_service.py"])
    monkeypatch.setattr(service, "_read_config", fail_config)

    assert service.main() == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err == "SANDBOX_CONFIG_SITE_DIR_PARENT_MODE_UNSAFE_4\n"
    assert "/opt/private" not in captured.err


@pytest.mark.skipif(
    os.environ.get("KIBER_RUN_DOCUMENT_SANDBOX_INTEGRATION") != "1",
    reason="opt-in: launches the real unshare/seccomp/Landlock boundary",
)
def test_real_namespace_seccomp_landlock_and_txt_startup_self_test(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    if not Path("/usr/bin/unshare").is_file() or not Path("/usr/bin/python3").is_file():
        pytest.skip("the fixed Linux namespace launch tools are unavailable")
    runtime_dir = tmp_path / "run"
    runtime_dir.mkdir(mode=0o700)
    runtime_dir.chmod(0o700)
    monkeypatch.setattr(service, "STARTUP_CHECK_DIR", runtime_dir)
    config_path = tmp_path / "document-sandbox.json"
    config_path.write_text("{}", encoding="utf-8")
    config_path.chmod(0o600)
    monkeypatch.setattr(service, "CONFIG_PATH", config_path)
    monkeypatch.setenv("KIBER_TEST_SECRET", "must-not-reach-parser")
    config = _config(tmp_path / "data")
    config = replace(
        config,
        python_executable=Path("/usr/bin/python3").resolve(),
        worker_script=Path(service.__file__).with_name("document_extract_worker.py").resolve(),
        site_dir=(Path(__file__).parents[1] / "src").resolve(),
    )

    service._startup_self_test(config)
    assert list(runtime_dir.iterdir()) == []
