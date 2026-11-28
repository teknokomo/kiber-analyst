from __future__ import annotations

import array
import fcntl
import hashlib
import os
import socket
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from kiber_analyst import telegram_transfer as transfer


def _open_fd_count() -> int:
    return len(os.listdir('/proc/self/fd'))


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
        'storage_limit_bytes': 128 * 1024**2, 'min_free_bytes': 0,
        'expected_data_uuid': None, 'require_mount': False,
        'allowed_export_uids': [os.getuid()],
    }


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
        transfer._send_packet(client, {
            'type': 'file', 'path': name, 'size_bytes': len(payload),
            'sha256': hashlib.sha256(payload).hexdigest(),
        }, fd=fd)
        os.close(fd)
        reply, received = transfer._receive_packet(client)
        os.unlink(path)
        if received is not None:
            os.close(received)
        if reply.get('ok') is not True:
            return reply
    transfer._send_packet(client, {'type': 'end', 'file_count': min(count, 4)})
    reply, received = transfer._receive_packet(client)
    if received is not None:
        os.close(received)
    return reply


def test_hung_client_does_not_block_budget_status_or_other_source_transfer(
    tmp_path, monkeypatch,
):
    config = _transfer_config(tmp_path)
    monkeypatch.setattr(transfer, 'TRANSFER_IDLE_TIMEOUT_SECONDS', 0.25)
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
    real_receive = transfer._receive_publish_register

    def mark_receive(connection, current_config, uid, source_id, project, parsed):
        entered_receive.set()
        return real_receive(connection, current_config, uid, source_id, project, parsed)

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
    assert _send_package(other)['ok'] is True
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
    assert hung_error == {'ok': False, 'error_code': 'TRANSFER_IDLE_TIMEOUT'}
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
    assert list((Path(config['data_root']) / '.transfer-incoming').iterdir()) == []


def test_read_only_budget_lock_is_bounded_and_status_remains_available(tmp_path, monkeypatch):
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
