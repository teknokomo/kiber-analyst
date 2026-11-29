from __future__ import annotations

import array
import contextlib
import fcntl
import hashlib
import json
import os
import socket
import tempfile
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from kiber_analyst import telegram_publisher
from kiber_analyst import telegram_transfer as transfer


def _open_fd_count() -> int:
    return len(os.listdir('/proc/self/fd'))


def test_destination_chat_normalizes_only_owned_private_directory_group(tmp_path: Path):
    old_gid = next((gid for gid in os.getgroups() if gid != os.getegid()), None)
    if old_gid is None:
        pytest.skip('no alternate supplementary group is available for this ownership test')

    imports = tmp_path / 'imports'
    chat = imports / '-10012345'
    chat.mkdir(mode=0o700, parents=True)
    chat.chmod(0o700)
    os.chown(chat, os.geteuid(), old_gid)
    existing = chat / 'existing-topic'
    existing.mkdir(mode=0o700)
    existing.chmod(0o700)
    os.chown(existing, os.geteuid(), old_gid)
    marker = existing / 'preserve.bin'
    marker.write_bytes(b'keep existing staged data')
    marker.chmod(0o600)
    os.chown(marker, os.geteuid(), old_gid)

    parent_fd = os.open(imports, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        chat_fd = telegram_publisher._destination_chat(
            parent_fd, '-10012345', uid=os.geteuid(), gid=os.getegid(),
        )
        try:
            assert os.fstat(chat_fd).st_uid == os.geteuid()
            assert os.fstat(chat_fd).st_gid == os.getegid()
            existing_info = os.stat(
                'existing-topic', dir_fd=chat_fd, follow_symlinks=False,
            )
            assert existing_info.st_mode & 0o777 == 0o700
            assert existing_info.st_gid == old_gid
        finally:
            os.close(chat_fd)
    finally:
        os.close(parent_fd)

    assert marker.read_bytes() == b'keep existing staged data'
    assert marker.stat().st_gid == old_gid


def test_destination_chat_does_not_normalize_mode_mismatch(tmp_path: Path):
    imports = tmp_path / 'imports'
    chat = imports / '-10012345'
    chat.mkdir(mode=0o750, parents=True)
    chat.chmod(0o750)
    parent_fd = os.open(imports, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        with pytest.raises(telegram_publisher.TransferError,
                           match='UNSAFE_DESTINATION_CHAT_DIRECTORY'):
            telegram_publisher._destination_chat(
                parent_fd, '-10012345', uid=os.geteuid(), gid=os.getegid(),
            )
    finally:
        os.close(parent_fd)
    assert chat.stat().st_mode & 0o777 == 0o750


def test_destination_chat_group_normalization_requires_private_directory_owner():
    import stat
    from types import SimpleNamespace

    expected_uid = os.geteuid()
    expected_mode = stat.S_IFDIR | 0o700
    assert telegram_publisher._can_normalize_destination_chat(
        SimpleNamespace(st_mode=expected_mode, st_uid=expected_uid, st_gid=os.getegid()),
        uid=expected_uid,
    )
    assert not telegram_publisher._can_normalize_destination_chat(
        SimpleNamespace(st_mode=expected_mode, st_uid=expected_uid + 1, st_gid=os.getegid()),
        uid=expected_uid,
    )
    assert not telegram_publisher._can_normalize_destination_chat(
        SimpleNamespace(st_mode=stat.S_IFDIR | 0o750, st_uid=expected_uid, st_gid=os.getegid()),
        uid=expected_uid,
    )


def test_receive_packet_closes_rights_on_truncation_and_accepts_next_packet():
    receiver, sender = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    fds = [os.open('/dev/null', os.O_RDONLY) for _ in range(8)]
    baseline = _open_fd_count()
    try:
        for _ in range(20):
            sender.sendmsg(
                [b'x' * (transfer.PACKET_MAX + 1)],
                [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array('i', fds[:1]))],
            )
            with pytest.raises(transfer.TransferError, match='TRANSFER_PROTOCOL_ERROR'):
                transfer._receive_packet(receiver)

        for _ in range(20):
            sender.sendmsg(
                [b'{"ok":true}'],
                [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array('i', fds))],
            )
            with pytest.raises(transfer.TransferError, match='TRANSFER_PROTOCOL_ERROR'):
                transfer._receive_packet(receiver)

        assert _open_fd_count() == baseline
        transfer._send_packet(sender, {'ok': True}, fd=fds[0])
        payload, received = transfer._receive_packet(receiver, expect_fd=True)
        assert payload == {'ok': True}
        assert received is not None
        os.close(received)
        assert os.read(fds[0], 0) == b''
        assert _open_fd_count() == baseline
    finally:
        receiver.close()
        sender.close()
        for fd in fds:
            os.close(fd)


def test_concurrent_file_reservations_do_not_overcommit_storage(tmp_path, monkeypatch):
    config = _transfer_config(tmp_path)
    config['storage_limit_bytes'] = 1024
    destination = Path(config['destination_root'])
    root_fd = os.open(destination, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    inputs = []
    for index in range(2):
        path = tmp_path / f'input-{index}'
        path.write_bytes(bytes([index + 1]) * 600)
        path.chmod(0o600)
        inputs.append(os.open(path, os.O_RDONLY | os.O_NOFOLLOW))
    barrier = threading.Barrier(2)
    budget_scans = 0
    original_storage_budget = transfer._storage_budget

    def count_storage_budgets(current_config):
        nonlocal budget_scans
        budget_scans += 1
        return original_storage_budget(current_config)

    monkeypatch.setattr(transfer, '_storage_budget', count_storage_budgets)

    def reserve(index):
        barrier.wait(timeout=5)
        try:
            return transfer._copy_descriptor(
                root_fd, ['media', str(index + 1), 'file.bin'], inputs[index],
                {'size_bytes': 600,
                 'sha256': hashlib.sha256(bytes([index + 1]) * 600).hexdigest()},
                exporter_uid=os.getuid(), remaining_bytes=1024, config=config,
            )
        except transfer.TransferError as exc:
            return exc.code

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(reserve, range(2)))
        assert sorted(results, key=str) == [600, 'INSUFFICIENT_SHARED_STORAGE']
        stored = [path for path in destination.rglob('file.bin') if path.is_file()]
        assert len(stored) == 1
        assert stored[0].stat().st_size == 600
        assert budget_scans == 1
    finally:
        os.close(root_fd)
        for fd in inputs:
            os.close(fd)


def _transfer_config(tmp_path: Path) -> dict:
    data_root = tmp_path / 'service-data'
    destination_root = data_root / 'imports'
    incoming = data_root / '.transfer-incoming'
    lock_root = tmp_path / 'locks'
    for directory in (data_root, destination_root, incoming, lock_root):
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        directory.chmod(0o700)
    return {
        'data_root': str(data_root), 'destination_root': str(destination_root),
        'lock_path': str(lock_root / 'transfer.lock'),
        'socket_path': str(lock_root / 'transfer.sock'), 'socket_gid': os.getgid(),
        'storage_limit_bytes': 128 * 1024**2, 'min_free_bytes': 0,
        'expected_data_uuid': None, 'require_mount': False,
        'allowed_export_uids': [os.getuid()],
    }


def test_open_incoming_directory_closes_descriptor_when_validation_fails(tmp_path):
    config = _transfer_config(tmp_path)
    incoming = Path(config['data_root']) / '.transfer-incoming'
    incoming.chmod(0o750)
    baseline = _open_fd_count()

    for _ in range(50):
        with pytest.raises(transfer.TransferError, match='UNSAFE_DIRECTORY'):
            transfer._open_incoming_directory(config)

    assert _open_fd_count() == baseline


def test_open_incoming_directory_rejects_symlink_without_leaking_descriptors(tmp_path):
    config = _transfer_config(tmp_path)
    incoming = Path(config['data_root']) / '.transfer-incoming'
    target = tmp_path / 'incoming-target'
    target.mkdir(mode=0o700)
    incoming.rmdir()
    incoming.symlink_to(target, target_is_directory=True)
    baseline = _open_fd_count()

    for _ in range(50):
        with pytest.raises(transfer.TransferError, match='TRANSFER_STORAGE_UNAVAILABLE'):
            transfer._open_incoming_directory(config)

    assert _open_fd_count() == baseline


def test_open_absolute_directory_closes_child_when_parent_close_fails(
    tmp_path, monkeypatch,
):
    baseline = _open_fd_count()
    original_close = os.close
    injected = False

    def fail_after_closing_once(fd):
        nonlocal injected
        original_close(fd)
        if not injected:
            injected = True
            raise OSError('simulated close failure')

    monkeypatch.setattr(transfer.os, 'close', fail_after_closing_once)
    with pytest.raises(OSError, match='simulated close failure'):
        transfer._open_absolute_directory(str(tmp_path))
    assert injected
    assert _open_fd_count() == baseline


def test_mkdir_open_closes_descriptor_if_validation_stat_fails(tmp_path, monkeypatch):
    parent = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    baseline = _open_fd_count()
    original_fstat = os.fstat
    injected = False

    def fail_once(fd):
        nonlocal injected
        if not injected:
            injected = True
            raise OSError('simulated fstat failure')
        return original_fstat(fd)

    monkeypatch.setattr(transfer.os, 'fstat', fail_once)
    try:
        with pytest.raises(OSError, match='simulated fstat failure'):
            transfer._mkdir_open(parent, 'private-child', uid=os.geteuid())
        assert injected
        assert _open_fd_count() == baseline
    finally:
        os.close(parent)


def test_remove_request_dir_closes_request_descriptor_once(tmp_path, monkeypatch):
    config = _transfer_config(tmp_path)
    incoming_fd, request_fd, request_id, request_dir, active_fd = (
        transfer._new_request_dir(config)
    )
    request_fd_number = request_fd
    original_rmtree = transfer.shutil.rmtree
    reused_fds = []

    def reuse_request_fd(path, *args, **kwargs):
        reused = os.open('/dev/null', os.O_RDONLY | os.O_CLOEXEC)
        reused_fds.append(reused)
        assert reused == request_fd_number
        original_rmtree(path, *args, **kwargs)

    monkeypatch.setattr(transfer.shutil, 'rmtree', reuse_request_fd)
    try:
        transfer._remove_request_dir(
            incoming_fd, request_fd, request_id, request_dir, active_fd, config,
        )
        assert len(reused_fds) == 1
        assert os.fstat(reused_fds[0]).st_mode
        assert os.read(reused_fds[0], 0) == b''
        assert not request_dir.exists()
    finally:
        for fd in reused_fds:
            with contextlib.suppress(OSError):
                os.close(fd)
        os.close(incoming_fd)


def test_remove_request_dir_closes_owned_descriptors_when_marker_check_fails(
    tmp_path, monkeypatch,
):
    config = _transfer_config(tmp_path)
    incoming_fd, request_fd, request_id, request_dir, active_fd = (
        transfer._new_request_dir(config)
    )

    def fail_marker(*_args):
        raise OSError('simulated marker read failure')

    monkeypatch.setattr(transfer, '_request_marker', fail_marker)
    try:
        with pytest.raises(OSError, match='simulated marker read failure'):
            transfer._remove_request_dir(
                incoming_fd, request_fd, request_id, request_dir, active_fd, config,
            )
        for fd in (request_fd, active_fd):
            with pytest.raises(OSError):
                os.fstat(fd)
        assert request_dir.is_dir()
    finally:
        os.close(incoming_fd)


def test_remove_request_dir_does_not_close_reused_fd_when_removal_fails(
    tmp_path, monkeypatch,
):
    config = _transfer_config(tmp_path)
    incoming_fd, request_fd, request_id, request_dir, active_fd = (
        transfer._new_request_dir(config)
    )
    sentinel_fds = []

    def fail_after_reusing_request_fd(path, *args, **kwargs):
        sentinel = os.open('/dev/null', os.O_RDONLY | os.O_CLOEXEC)
        sentinel_fds.append(sentinel)
        assert sentinel == request_fd
        raise OSError('simulated removal failure')

    monkeypatch.setattr(transfer.shutil, 'rmtree', fail_after_reusing_request_fd)
    try:
        with pytest.raises(OSError, match='simulated removal failure'):
            transfer._remove_request_dir(
                incoming_fd, request_fd, request_id, request_dir, active_fd, config,
            )
        assert os.fstat(sentinel_fds[0]).st_mode
        with pytest.raises(OSError):
            os.fstat(active_fd)
        assert request_dir.is_dir()
    finally:
        for fd in sentinel_fds:
            with contextlib.suppress(OSError):
                os.close(fd)
        os.close(incoming_fd)


def test_remove_request_dir_does_not_close_reused_fd_when_fsync_fails(
    tmp_path, monkeypatch,
):
    config = _transfer_config(tmp_path)
    incoming_fd, request_fd, request_id, request_dir, active_fd = (
        transfer._new_request_dir(config)
    )
    original_fsync = os.fsync
    sentinel_fds = []

    def fail_after_reusing_request_fd(fd):
        if fd == incoming_fd:
            sentinel = os.open('/dev/null', os.O_RDONLY | os.O_CLOEXEC)
            sentinel_fds.append(sentinel)
            assert sentinel == request_fd
            raise OSError('simulated directory fsync failure')
        return original_fsync(fd)

    monkeypatch.setattr(transfer.os, 'fsync', fail_after_reusing_request_fd)
    try:
        with pytest.raises(OSError, match='simulated directory fsync failure'):
            transfer._remove_request_dir(
                incoming_fd, request_fd, request_id, request_dir, active_fd, config,
            )
        assert not request_dir.exists()
        assert os.fstat(sentinel_fds[0]).st_mode
        with pytest.raises(OSError):
            os.fstat(active_fd)
    finally:
        for fd in sentinel_fds:
            with contextlib.suppress(OSError):
                os.close(fd)
        os.close(incoming_fd)


def test_concurrent_request_cleanup_keeps_other_transfer_socket_open(
    tmp_path, monkeypatch,
):
    config = _transfer_config(tmp_path)
    first = transfer._new_request_dir(config)
    second = transfer._new_request_dir(config)
    first_incoming, first_request_fd, first_id, first_dir, first_active = first
    second_incoming, second_request_fd, second_id, second_dir, second_active = second
    request_fd_number = first_request_fd
    rmtree_entered = threading.Event()
    socket_ready = threading.Event()
    cleanup_finished = threading.Event()
    original_rmtree = transfer.shutil.rmtree
    sockets = []
    second_cleaned = False

    def pause_first_rmtree(path, *args, **kwargs):
        if Path(path) == first_dir:
            rmtree_entered.set()
            assert socket_ready.wait(5)
        original_rmtree(path, *args, **kwargs)

    monkeypatch.setattr(transfer.shutil, 'rmtree', pause_first_rmtree)

    def cleanup_first():
        try:
            transfer._remove_request_dir(
                first_incoming, first_request_fd, first_id, first_dir,
                first_active, config,
            )
        finally:
            cleanup_finished.set()

    def use_second_transfer_socket():
        assert rmtree_entered.wait(5)
        left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        sockets.extend((left, right))
        assert left.fileno() == request_fd_number
        socket_ready.set()
        assert cleanup_finished.wait(5)
        os.fstat(left.fileno())
        os.fstat(right.fileno())
        left.sendall(b'live')
        assert right.recv(4) == b'live'

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            cleanup = pool.submit(cleanup_first)
            concurrent_transfer = pool.submit(use_second_transfer_socket)
            cleanup.result(timeout=10)
            concurrent_transfer.result(timeout=10)
        transfer._remove_request_dir(
            second_incoming, second_request_fd, second_id, second_dir,
            second_active, config,
        )
        second_cleaned = True
    finally:
        cleanup_finished.set()
        socket_ready.set()
        if not second_cleaned:
            with contextlib.suppress(BaseException):
                transfer._remove_request_dir(
                    second_incoming, second_request_fd, second_id, second_dir,
                    second_active, config,
                )
        for item in sockets:
            with contextlib.suppress(OSError):
                item.close()
        os.close(first_incoming)
        os.close(second_incoming)


def _start_handler(config: dict, request: dict):
    server, client = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    client.settimeout(3)

    def run():
        try:
            transfer._handle_connection(server, config)
        finally:
            server.close()

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    transfer._send_packet(client, request)
    response, received = transfer._receive_packet(client)
    if received is not None:
        os.close(received)
    return client, thread, response


def _send_package(client: socket.socket, *, count: int = 4) -> dict:
    names = ['messages.jsonl', 'services.jsonl', 'manifest.json', 'services_manifest.json']
    for index, name in enumerate(names[:count]):
        payload = f'synthetic-{index}'.encode()
        # A private, singly-linked regular file matches the descriptor contract.
        fd, path = tempfile.mkstemp(prefix='kiber-transfer-test-')
        os.write(fd, payload)
        os.fchmod(fd, 0o600)
        try:
            transfer._send_packet(client, {
                'type': 'file', 'path': name, 'size_bytes': len(payload),
                'sha256': hashlib.sha256(payload).hexdigest(),
            }, fd=fd)
            while True:
                reply, received = transfer._receive_packet(client)
                if received is not None:
                    os.close(received)
                if reply.get('progress') is True:
                    continue
                if reply.get('ok') is not True or reply.get('received') is not True:
                    return reply
                break
        finally:
            os.close(fd)
            os.unlink(path)
    transfer._send_packet(client, {'type': 'end', 'file_count': min(count, 4)})
    while True:
        reply, received = transfer._receive_packet(client)
        if received is not None:
            os.close(received)
        if reply.get('progress') is True:
            continue
        return reply


def test_hung_client_does_not_block_budget_status_or_other_source_transfer(
    tmp_path, monkeypatch,
):
    config = _transfer_config(tmp_path)
    monkeypatch.setattr(transfer, 'TRANSFER_IDLE_TIMEOUT_SECONDS', 0.25)
    monkeypatch.setattr(transfer, 'TRANSFER_PROGRESS_TIMEOUT_SECONDS', 0.25)
    monkeypatch.setattr(transfer, 'TRANSFER_HEARTBEAT_INTERVAL_SECONDS', 0.05)
    monkeypatch.setattr(transfer, '_require_project', lambda _config, _project: None)
    monkeypatch.setattr(
        transfer, '_publisher_handle',
        lambda action, source_id, _config_path: {'status': action, 'source_id': source_id},
    )
    monkeypatch.setattr(
        transfer, '_broker_call',
        lambda _config, _command, *_args: {'registered': True},
    )
    entered_receive = threading.Event()
    receive_errors = []
    real_receive = transfer._receive_publish_register

    def mark_receive(connection, current_config, uid, source_id, project, parsed, *, send_lock=None):
        entered_receive.set()
        try:
            return real_receive(
                connection, current_config, uid, source_id, project, parsed,
                send_lock=send_lock,
            )
        except BaseException as exc:
            receive_errors.append(exc)
            raise

    monkeypatch.setattr(transfer, '_receive_publish_register', mark_receive)
    source_a = 'telegram:-1009000:topic:1'
    source_b = 'telegram:-1009000:topic:2'

    hung, hung_thread, ready = _start_handler(config, {
        'version': 1, 'action': 'copy', 'source_id': source_a, 'project': 'sample-project',
    })
    assert ready == {'ok': True, 'ready': True}
    assert entered_receive.wait(2)
    keepalive_stop = threading.Event()

    def keep_hung_session_alive():
        while not keepalive_stop.wait(0.05):
            try:
                transfer._send_packet(hung, {'type': 'heartbeat'})
            except transfer.TransferError:
                return

    keepalive = threading.Thread(target=keep_hung_session_alive, daemon=True)
    keepalive.start()

    budget, budget_thread, budget_ready = _start_handler(config, {
        'version': 1, 'action': 'budget', 'source_id': source_a, 'project': None,
    })
    assert (budget_ready.get('ok') is True
            or budget_ready.get('error_code') == 'TRANSFER_BUSY')
    budget.close()
    budget_thread.join(2)
    assert not budget_thread.is_alive()

    status, status_thread, status_ready = _start_handler(config, {
        'version': 1, 'action': 'status', 'source_id': source_a,
        'project': 'sample-project',
    })
    assert status_ready['ok'] is True
    status.close()
    status_thread.join(2)
    assert not status_thread.is_alive()

    other, other_thread, other_ready = _start_handler(config, {
        'version': 1, 'action': 'copy', 'source_id': source_b,
        'project': 'sample-project',
    })
    assert other_ready == {'ok': True, 'ready': True}
    try:
        other_result = _send_package(other)
    except transfer.TransferError as exc:
        pytest.fail(f'{exc.code}; server-side receive errors: {receive_errors}')
    assert other_result['ok'] is True, other_result
    other.close()
    other_thread.join(2)
    assert not other_thread.is_alive()

    conflict, conflict_thread, conflict_ready = _start_handler(config, {
        'version': 1, 'action': 'copy', 'source_id': source_a,
        'project': 'sample-project',
    })
    assert conflict_ready == {'ok': True, 'ready': True}
    conflict_error, received = transfer._receive_packet(conflict)
    if received is not None:
        os.close(received)
    assert conflict_error == {'ok': False, 'error_code': 'TRANSFER_BUSY'}
    conflict.close()
    conflict_thread.join(2)

    keepalive_stop.set()
    keepalive.join(1)
    while True:
        hung_error, received = transfer._receive_packet(hung)
        if received is not None:
            os.close(received)
        if not hung_error.get('progress'):
            break
    assert hung_error == {'ok': False, 'error_code': 'TRANSFER_IDLE_TIMEOUT'}, receive_errors
    hung.close()
    hung_thread.join(2)
    assert not hung_thread.is_alive()

    resumed, resumed_thread, resumed_ready = _start_handler(config, {
        'version': 1, 'action': 'copy', 'source_id': source_a,
        'project': 'sample-project',
    })
    assert resumed_ready == {'ok': True, 'ready': True}
    assert _send_package(resumed)['ok'] is True
    resumed.close()
    resumed_thread.join(2)
    assert not resumed_thread.is_alive()
    # The failed request may be retained if another source is in the short
    # publish critical section. Verified startup recovery removes that marked
    # stale request once all active transfers have released their locks.
    _recovered, unresolved = transfer._recover_abandoned_requests(config)
    assert unresolved == 0
    assert list((Path(config['data_root']) / '.transfer-incoming').iterdir()) == []


def test_heartbeats_cannot_keep_an_incomplete_transfer_open_past_session_deadline(
    tmp_path, monkeypatch,
):
    config = _transfer_config(tmp_path)
    monkeypatch.setattr(transfer, 'TRANSFER_IDLE_TIMEOUT_SECONDS', 1.0)
    monkeypatch.setattr(transfer, 'TRANSFER_MAX_SESSION_SECONDS', 0.8)
    monkeypatch.setattr(transfer, 'TRANSFER_HEARTBEAT_INTERVAL_SECONDS', 0.05)
    monkeypatch.setattr(transfer, '_require_project', lambda _config, _project: None)
    receive_errors = []
    server_failed = threading.Event()
    real_receive = transfer._receive_publish_register

    def capture_receive_error(connection, current_config, uid, source_id, project,
                              parsed, *, send_lock=None):
        try:
            return real_receive(
                connection, current_config, uid, source_id, project, parsed,
                send_lock=send_lock,
            )
        except BaseException as exc:
            receive_errors.append(exc)
            server_failed.set()
            raise

    monkeypatch.setattr(transfer, '_receive_publish_register', capture_receive_error)
    client, handler, ready = _start_handler(config, {
        'version': 1, 'action': 'copy', 'source_id': 'telegram:-1009000:topic:1',
        'project': 'sample-project',
    })
    assert ready == {'ok': True, 'ready': True}
    stop = threading.Event()
    heartbeat_until = time.monotonic() + 0.45

    def keep_session_alive():
        while (not stop.wait(0.02) and not server_failed.is_set()
               and time.monotonic() < heartbeat_until):
            try:
                transfer._send_packet(client, {'type': 'heartbeat'})
            except transfer.TransferError:
                return

    pinger = threading.Thread(target=keep_session_alive, daemon=True)
    pinger.start()
    deadline = time.monotonic() + 2
    try:
        while time.monotonic() < deadline:
            try:
                response, received = transfer._receive_packet(client)
            except transfer.TransferError as exc:
                pytest.fail(f'{exc.code}; server receive errors: {receive_errors}')
            if received is not None:
                os.close(received)
            if response.get('progress') is not True:
                break
        else:
            pytest.fail('session did not terminate at its absolute deadline')
        assert response == {'ok': False, 'error_code': 'TRANSFER_SESSION_TIMEOUT'}, receive_errors
    finally:
        stop.set()
        pinger.join(1)
        client.close()
        handler.join(2)
    assert not pinger.is_alive()
    assert not handler.is_alive()
    assert list((Path(config['data_root']) / '.transfer-incoming').iterdir()) == []


def test_heartbeats_do_not_extend_transfer_progress_deadline(tmp_path, monkeypatch):
    config = _transfer_config(tmp_path)
    monkeypatch.setattr(transfer, 'TRANSFER_IDLE_TIMEOUT_SECONDS', 1.0)
    monkeypatch.setattr(transfer, 'TRANSFER_PROGRESS_TIMEOUT_SECONDS', 0.8)
    monkeypatch.setattr(transfer, 'TRANSFER_MAX_SESSION_SECONDS', 3.0)
    monkeypatch.setattr(transfer, 'TRANSFER_HEARTBEAT_INTERVAL_SECONDS', 0.05)
    monkeypatch.setattr(transfer, '_require_project', lambda _config, _project: None)
    client, handler, ready = _start_handler(config, {
        'version': 1, 'action': 'copy', 'source_id': 'telegram:-1009000:topic:1',
        'project': 'sample-project',
    })
    assert ready == {'ok': True, 'ready': True}
    stop = threading.Event()
    heartbeat_until = time.monotonic() + 0.55

    def keep_session_alive():
        while not stop.wait(0.02) and time.monotonic() < heartbeat_until:
            try:
                transfer._send_packet(client, {'type': 'heartbeat'})
            except transfer.TransferError:
                return

    pinger = threading.Thread(target=keep_session_alive, daemon=True)
    pinger.start()
    deadline = time.monotonic() + 2
    try:
        while time.monotonic() < deadline:
            response, received = transfer._receive_packet(client)
            if received is not None:
                os.close(received)
            if response.get('progress') is not True:
                break
        else:
            pytest.fail('heartbeats kept an unproductive transfer open')
        assert response == {'ok': False, 'error_code': 'TRANSFER_IDLE_TIMEOUT'}
    finally:
        stop.set()
        pinger.join(1)
        client.close()
        handler.join(2)
    assert not pinger.is_alive()
    assert not handler.is_alive()
    assert list((Path(config['data_root']) / '.transfer-incoming').iterdir()) == []


def test_recovery_removes_only_proven_abandoned_request_directories(tmp_path):
    config = _transfer_config(tmp_path)
    incoming_path = Path(config['data_root']) / '.transfer-incoming'
    incoming_fd = transfer._open_incoming_directory(config)
    request_ids = [uuid.uuid4().hex for _ in range(3)]
    active_lock_fd = None

    def create_request(request_id, *, marked):
        request_fd = transfer._mkdir_open(incoming_fd, request_id, uid=os.geteuid())
        lock_fd = os.open(
            transfer.REQUEST_LOCK,
            os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o600, dir_fd=request_fd,
        )
        if marked:
            marker = json.dumps({
                'version': 1, 'request_id': request_id,
                'service_id': transfer._request_service_id(config),
            }, sort_keys=True, separators=(',', ':')).encode()
            marker_fd = os.open(
                transfer.REQUEST_MARKER,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                0o600, dir_fd=request_fd,
            )
            os.write(marker_fd, marker)
            os.fsync(marker_fd)
            os.close(marker_fd)
        exports_fd = transfer._mkdir_open(request_fd, 'exports', uid=os.geteuid())
        if request_id == request_ids[0]:
            payload_fd = os.open(
                'abandoned.bin', os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                0o600, dir_fd=exports_fd,
            )
            os.write(payload_fd, b'x' * 257)
            os.close(payload_fd)
        os.fsync(exports_fd)
        os.close(exports_fd)
        os.fsync(request_fd)
        if request_id == request_ids[1]:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return request_fd, lock_fd
        os.close(lock_fd)
        os.close(request_fd)
        return None

    create_request(request_ids[0], marked=True)
    active_fds = create_request(request_ids[1], marked=True)
    create_request(request_ids[2], marked=False)
    os.close(incoming_fd)
    active_request_fd, active_lock_fd = active_fds
    try:
        recovered, unresolved = transfer._recover_abandoned_requests(config)
        assert recovered == 1
        assert unresolved == 1
        assert not (incoming_path / request_ids[0]).exists()
        assert (incoming_path / request_ids[1]).is_dir()
        assert (incoming_path / request_ids[2]).is_dir()
        _available, _free, used = transfer._storage_budget(config)
        assert used < 257 + 100
    finally:
        fcntl.flock(active_lock_fd, fcntl.LOCK_UN)
        os.close(active_lock_fd)
        os.close(active_request_fd)


def test_request_cleanup_contention_retains_marked_tree_until_verified_recovery(tmp_path):
    config = _transfer_config(tmp_path)
    incoming_fd, request_fd, request_id, request_dir, active_fd = transfer._new_request_dir(config)
    payload = request_dir / 'exports' / 'retained.bin'
    payload.write_bytes(b'known request payload')
    payload.chmod(0o600)
    before_used = transfer._storage_budget(config)[2]
    try:
        with transfer._exclusive_service_lock(config):
            transfer._finish_request_dir(
                incoming_fd, request_fd, request_id, request_dir, active_fd, config,
            )
            assert request_dir.is_dir()
            assert (request_dir / transfer.REQUEST_MARKER).is_file()
            assert config['_recovery_required'] == 1
            assert transfer._storage_budget(config)[2] >= before_used
    finally:
        os.close(incoming_fd)

    recovered, unresolved = transfer._recover_abandoned_requests(config)
    assert (recovered, unresolved) == (1, 0)
    assert not request_dir.exists()
    assert transfer._storage_budget(config)[2] < before_used


def test_budget_fails_fast_but_status_remains_available_during_storage_critical_section(
    tmp_path, monkeypatch,
):
    config = _transfer_config(tmp_path)
    monkeypatch.setattr(transfer, '_require_project', lambda _config, _project: None)
    monkeypatch.setattr(
        transfer, '_publisher_handle',
        lambda action, source_id, _config_path: {'status': action, 'source_id': source_id},
    )
    lock_fd = os.open(config['lock_path'], os.O_RDWR | os.O_CREAT, 0o600)
    fcntl.flock(lock_fd, fcntl.LOCK_EX)
    try:
        budget, budget_thread, busy = _start_handler(config, {
            'version': 1, 'action': 'budget', 'source_id': 'telegram:-1009000:topic:1',
            'project': None,
        })
        assert busy == {'ok': False, 'error_code': 'TRANSFER_BUSY'}
        budget.close()
        budget_thread.join(1)
        assert not budget_thread.is_alive()

        status, status_thread, available = _start_handler(config, {
            'version': 1, 'action': 'status', 'source_id': 'telegram:-1009000:topic:1',
            'project': 'sample-project',
        })
        assert available['ok'] is True
        status.close()
        status_thread.join(1)
        assert not status_thread.is_alive()
    finally:
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)


def test_effective_storage_limit_is_shared_by_exporter_and_publisher_configs(tmp_path):
    config = _transfer_config(tmp_path)
    request_dir = tmp_path / 'temporary-request'
    request_dir.mkdir(mode=0o700)
    effective_limit = 17 * 1024**2

    path = transfer._publisher_config(
        config, request_dir, storage_limit_bytes=effective_limit,
    )

    publisher = json.loads(Path(path).read_text(encoding='utf-8'))
    exporter = json.loads(Path(publisher['export_config']).read_text(encoding='utf-8'))
    assert publisher['storage_limit_bytes'] == effective_limit
    assert exporter['storage_limit_bytes'] == effective_limit


def test_bound_socket_cleanup_only_unlinks_the_inode_created_by_listener(tmp_path):
    path = tmp_path / 'transfer.sock'
    replacement_path = tmp_path / 'replacement.sock'
    parent_fd = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    original = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    replacement = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    try:
        original.bind(str(path))
        original_info = path.lstat()
        original_identity = (original_info.st_dev, original_info.st_ino)
        replacement.bind(str(replacement_path))
        replacement_info = replacement_path.lstat()
        replacement_identity = (replacement_info.st_dev, replacement_info.st_ino)
        assert replacement_identity != original_identity
        os.replace(replacement_path, path)
        assert transfer._unlink_bound_socket(parent_fd, path.name, original_identity) is False
        assert path.exists()
        assert transfer._unlink_bound_socket(parent_fd, path.name, replacement_identity) is True
        assert not path.exists()
    finally:
        original.close()
        replacement.close()
        path.unlink(missing_ok=True)
        replacement_path.unlink(missing_ok=True)
        os.close(parent_fd)


def test_missing_required_volume_is_rejected_before_transfer_storage_is_created(
    tmp_path, monkeypatch,
):
    from kiber_analyst import telegram_publisher

    config = _transfer_config(tmp_path)
    config['require_mount'] = True
    config['expected_data_uuid'] = '00000000-0000-4000-8000-000000000000'
    monkeypatch.setattr(transfer, '_require_project', lambda _config, _project: None)

    def missing_mount(_config):
        raise telegram_publisher.TransferError('DATA_DISK_NOT_MOUNTED')

    monkeypatch.setattr(telegram_publisher, '_check_mount', missing_mount)
    client, thread, result = _start_handler(config, {
        'version': 1, 'action': 'copy', 'source_id': 'telegram:-1009000:topic:1',
        'project': 'sample-project',
    })
    assert result == {'ok': False, 'error_code': 'DATA_DISK_NOT_MOUNTED'}
    assert list((Path(config['data_root']) / '.transfer-incoming').iterdir()) == []
    client.close()
    thread.join(1)
    assert not thread.is_alive()


def test_exporter_preserves_retryable_busy_code(monkeypatch):
    from kiber_analyst import telegram_exporter

    def busy(*_args, **_kwargs):
        raise transfer.TransferError('TRANSFER_BUSY')

    monkeypatch.setattr(transfer, 'client_call', busy)
    with pytest.raises(telegram_exporter.ExportError) as error:
        telegram_exporter.transfer_helper_call(
            {'transfer_socket': '/run/kiber-transfer.sock'}, 'budget',
            'telegram:-1009000:topic:1',
        )
    assert error.value.error_code == 'TRANSFER_BUSY'
    assert error.value.safe_message == 'The transfer service is busy; retry the request shortly.'
