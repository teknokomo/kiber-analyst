from __future__ import annotations

import hashlib
import json
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest

from kiber_analyst.telegram_transfer import TransferError, _copy_descriptor, _path_parts


def _drop_to(uid: int, gid: int, supplementary: tuple[int, ...] = ()):
    os.setgroups(list(supplementary))
    os.setgid(gid)
    os.setuid(uid)


def _write_private(path: Path, data: dict, *, mode: int = 0o600) -> None:
    path.write_text(json.dumps(data, sort_keys=True) + '\n', encoding='utf-8')
    path.chmod(mode)


def _wait_socket(path: Path, process: subprocess.Popen, timeout: float = 10) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return
        if process.poll() is not None:
            details = process.stderr.read().decode('utf-8', 'replace') if process.stderr else ''
            raise AssertionError(
                'isolated transfer service exited before binding its socket: '
                + details[-2000:]
            )
        time.sleep(0.05)
    raise AssertionError('isolated transfer service did not bind its socket')


def _control_command(socket_path: Path, source_id: str, operation: str,
                     project: str | None = None, *, home: Path,
                     expected_exit: int = 0) -> dict:
    script = r'''
import json, os, pwd, sys
from kiber_analyst import telegram_exporter
from kiber_analyst.telegram_control import main
from types import SimpleNamespace
pwd.getpwuid = lambda _uid: SimpleNamespace(pw_dir=sys.argv[4])
class FakeTelegram:
    def __init__(self, _config): self.pages = 0
    def info(self, _chat): return {'id': -10012345, 'forum': True, 'title': 'Synthetic'}
    def title(self, _chat, _topic): return 'Topic without attachments'
    def page(self, _chat, _topic, _limit, _before):
        self.pages += 1
        return [] if self.pages > 1 else [{
            'id': 2049, 'date': '2026-01-01T00:00:00Z', 'sender': 'Synthetic',
            'senderId': 42, 'text': 'Synthetic topic without media', 'media': None,
            'full': {'replyTo': {'forumTopic': True, 'topMsgId': 2049}},
        }]
    def media_metadata(self, _chat, _ids, peer_type='supergroup'): return {}
    def service_page(self, _chat, _topic, _limit, _before): return []
telegram_exporter.Client = FakeTelegram
os.environ['SSH_ORIGINAL_COMMAND'] = sys.argv[3]
sys.exit(main())
'''
    env = dict(os.environ)
    env['PYTHONPATH'] = str(Path(__file__).parents[1] / 'src')
    command = f'{operation} {source_id}' + (f' {project}' if project else '')
    process = subprocess.run(
    [sys.executable, '-c', script, str(socket_path), source_id, command, str(home)],
        text=True, capture_output=True, env=env,
        preexec_fn=lambda: _drop_to(12002, 12002, (12003,)),
        check=False,
    )
    assert process.returncode == expected_exit, process.stderr
    return json.loads(process.stdout)


def _send_broker(socket_path: Path, command: str, *args: str) -> dict:
    client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        client.connect(str(socket_path))
        client.sendall((json.dumps([command, *args]) + '\n').encode())
        with client.makefile('rb') as stream:
            response = json.loads(stream.readline(64 * 1024))
        return response
    finally:
        client.close()


@pytest.mark.skipif(os.geteuid() != 0, reason='different-UID transfer test requires a disposable root container')
def test_two_uid_export_transfer_register_dry_run_and_ingest(tmp_path: Path):
    source_id = 'telegram:-10012345:topic:2049'
    project = 'synthetic-project'
    for directory in (tmp_path.parent.parent, tmp_path.parent, tmp_path):
        directory.chmod(0o755)
    base = tmp_path / 'uid-transfer'
    base.mkdir(mode=0o755)
    base.chmod(0o755)
    sockets = base / 'sockets'
    sockets.mkdir(mode=0o755)
    sockets.chmod(0o755)
    os.chown(sockets, 12001, 12001)

    app_root = base / 'application'
    data_root = app_root
    destination_root = app_root / 'imports'
    export_root = base / 'exports'
    lock_root = base / 'locks'
    config_root = base / 'service-config'
    home = base / 'exporter-home'
    for directory in (data_root, app_root, destination_root, lock_root, config_root, home,
                      home / '.config' / 'kiber-analyst', home / 'telegram',
                      app_root / 'broker', destination_root / '.broker'):
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        directory.chmod(0o700)

    export_root.mkdir(mode=0o700)
    os.chown(export_root, 12002, 12002)
    os.chown(data_root, 12001, 12001)
    os.chown(app_root, 12001, 12001)
    os.chown(destination_root, 12001, 12001)
    os.chown(destination_root / '.broker', 12001, 12001)
    os.chown(app_root / 'broker', 12001, 12001)
    os.chown(lock_root, 12001, 12001)
    os.chown(config_root, 12001, 12001)

    # Reproduce an existing private destination directory created when the
    # importer used its supplementary transfer group. The contents must stay
    # intact while the publisher normalizes the directory's group.
    existing_chat = destination_root / '-10012345'
    existing_chat.mkdir(mode=0o700)
    os.chown(existing_chat, 12001, 12003)
    existing_scope = existing_chat / 'existing-topic'
    existing_scope.mkdir(mode=0o700)
    os.chown(existing_scope, 12001, 12003)
    existing_marker = existing_scope / 'preserve.bin'
    existing_marker.write_bytes(b'preserve existing destination content')
    existing_marker.chmod(0o600)
    os.chown(existing_marker, 12001, 12003)

    # The control entrypoint is real; only pwd's account lookup is redirected
    # to this synthetic home so the test never edits the host account database.
    for directory in (home, home / '.config', home / '.config' / 'kiber-analyst',
                      home / 'telegram'):
        os.chown(directory, 12002, 12002)
        os.chmod(directory, 0o700)
    exporter_config = home / '.config' / 'kiber-analyst' / 'telegram-export.json'
    _write_private(exporter_config, {
        'export_root': str(export_root), 'storage_root': str(export_root),
        'telegram_cli': '/usr/bin/false', 'telegram_home': str(home / 'telegram'),
        'transfer_socket': str(sockets / 'transfer.sock'),
        'storage_limit_bytes': 1024**3, 'min_free_bytes': 0,
        'expected_mount_uuid': None,
    })
    os.chown(exporter_config, 12002, 12002)

    broker_socket = sockets / 'broker.sock'
    broker_code = r'''
import json, os, socket, sys, uuid
from pathlib import Path
from kiber_analyst import broker
broker.RESERVE = 0
root, socket_path = Path(sys.argv[1]), sys.argv[2]
def worker(action, **kwargs):
    if action == 'project-catalog':
        return {'projects': [{'slug': 'synthetic-project', 'title': 'Synthetic'}]}
    if action == 'source-overview':
        return {'threads': 0, 'items': 0, 'nonempty': 0, 'incomplete': 0}
    if action == 'status':
        return {'state': 'done', 'progress': {}}
    if action == 'result':
        return {}
    raise AssertionError('unexpected worker operation')
def submit(argv, *, idempotency_key):
    return {'job_id': str(uuid.uuid5(uuid.NAMESPACE_OID, idempotency_key))}
app = broker.Broker(root, {}, worker_api=worker, submit=submit,
                    authorized_projects={'synthetic-project'})
server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
server.bind(socket_path)
server.listen(8)
while True:
    conn, _ = server.accept()
    with conn, conn.makefile('rb') as stream:
        raw = stream.readline(64 * 1024)
        try:
            tokens = json.loads(raw)
            result = {'ok': True, **app.handle('client', tokens[0], *tokens[1:])}
        except Exception as exc:
            result = {'ok': False, 'error_code': str(exc)}
        conn.sendall((json.dumps(result) + '\n').encode())
'''
    service_code = r'''
import sys
from kiber_analyst.telegram_transfer import load_config, serve
serve(load_config(sys.argv[1]))
'''
    env = dict(os.environ)
    env['PYTHONPATH'] = str(Path(__file__).parents[1] / 'src')
    broker_process = subprocess.Popen(
        [sys.executable, '-c', broker_code, str(app_root), str(broker_socket)],
        env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
        preexec_fn=lambda: _drop_to(12001, 12001),
    )
    transfer_socket = sockets / 'transfer.sock'
    service_config_path = config_root / 'transfer.json'
    _write_private(service_config_path, {
        'version': 1, 'socket_path': str(transfer_socket), 'socket_gid': 12003,
        'allowed_export_uids': [12002], 'data_root': str(data_root),
        'destination_root': str(destination_root), 'broker_socket': str(broker_socket),
        'storage_limit_bytes': 256 * 1024**2, 'min_free_bytes': 0,
        'expected_data_uuid': None, 'require_mount': False,
        'lock_path': str(lock_root / 'transfer.lock'),
    })
    os.chown(service_config_path, 12001, 12001)
    service_process = None
    try:
        _wait_socket(broker_socket, broker_process)
        service_process = subprocess.Popen(
            [sys.executable, '-c', service_code, str(service_config_path)],
            env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
            preexec_fn=lambda: _drop_to(12001, 12001, (12003,)),
        )
        _wait_socket(transfer_socket, service_process)

        budget_before_export = _control_command(
            transfer_socket, source_id, 'budget', home=home,
        )
        assert budget_before_export['ok'] is True, budget_before_export
        export_result = _control_command(transfer_socket, source_id, 'export', home=home)
        assert export_result['ok'] is True
        assert export_result['result']['complete'] is True
        services_result = _control_command(transfer_socket, source_id, 'services', home=home)
        assert services_result['ok'] is True
        status_result = _control_command(transfer_socket, source_id, 'status', home=home)
        assert status_result['ok'] is True

        rejected = _control_command(
            transfer_socket, source_id, 'transfer', 'not-granted', home=home,
            expected_exit=1,
        )
        assert rejected['error_code'] == 'PROJECT_NOT_ALLOWED'

        invalid_source = _control_command(
            transfer_socket, 'telegram:-10012345:topic:0', 'transfer', project,
            home=home, expected_exit=1,
        )
        assert invalid_source['error_code'] == 'INVALID_SOURCE_ID'

        # The transfer service must reject changed package bytes against the
        # exporter manifest before publishing or registering the source.
        export_dir = export_root / '-10012345' / '2049'
        messages_path = export_dir / 'messages.jsonl'
        original_messages = messages_path.read_bytes()
        tampered_messages = original_messages.replace(
            b'Synthetic topic without media', b'Synthetic topic altered media', 1,
        )
        assert tampered_messages != original_messages
        messages_path.write_bytes(tampered_messages)
        messages_path.chmod(0o600)
        tampered = _control_command(
            transfer_socket, source_id, 'transfer', project, home=home,
            expected_exit=1,
        )
        assert tampered['error_code'] == 'EXPORT_MANIFEST_MISMATCH'
        assert not (destination_root / '-10012345' / '2049').exists()
        messages_path.write_bytes(original_messages)
        messages_path.chmod(0o600)

        result = _control_command(
            transfer_socket, source_id, 'transfer', project, home=home,
        )
        assert existing_marker.read_bytes() == b'preserve existing destination content'
        assert existing_chat.stat().st_uid == 12001
        assert existing_chat.stat().st_gid == 12001
        assert existing_chat.stat().st_mode & 0o777 == 0o700
        assert existing_scope.stat().st_gid == 12003
        assert existing_marker.stat().st_gid == 12003
        package_entries = sorted(
            str(path.relative_to(export_root / '-10012345' / '2049'))
            for path in (export_root / '-10012345' / '2049').rglob('*')
        )
        assert 'messages.jsonl' in package_entries
        assert '.pages' in package_entries
        assert result['ok'] is True and result['result']['registered'] is True
        assert result['result']['project'] == project
        assert result['result']['source_id'] == source_id
        budget = _control_command(transfer_socket, source_id, 'budget', home=home)
        assert budget['ok'] is True
        transfer_status = _control_command(
            transfer_socket, source_id, 'transfer-status', project, home=home,
        )
        assert transfer_status['ok'] is True
        stage = destination_root / '-10012345' / '2049'
        assert not (stage / '.pages').exists()
        message_hash = hashlib.sha256((stage / 'messages.jsonl').read_bytes()).hexdigest()
        transfer_hash = hashlib.sha256((stage / 'telegram_transfer_manifest.json').read_bytes()).hexdigest()

        dry = _send_broker(broker_socket, 'ingest-dry-run', source_id, project)
        assert dry['ok'] is True and dry['request_id']
        ingest = _send_broker(broker_socket, 'ingest', source_id, project)
        assert ingest['ok'] is True and ingest['request_id']

        repeated = _control_command(transfer_socket, source_id, 'transfer', project, home=home)
        assert repeated['ok'] is True and repeated['result']['registered'] is True
        assert hashlib.sha256((stage / 'messages.jsonl').read_bytes()).hexdigest() == message_hash
        assert hashlib.sha256((stage / 'telegram_transfer_manifest.json').read_bytes()).hexdigest() == transfer_hash
        assert (stage / 'messages.jsonl').stat().st_size > 0
    finally:
        for process in (service_process, broker_process):
            if process is not None and process.poll() is None:
                process.send_signal(signal.SIGTERM)
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


def test_transfer_path_allowlist_and_descriptor_hash_mismatch(tmp_path: Path):
    assert _path_parts('messages.jsonl') == ['messages.jsonl']
    assert _path_parts('media/2049/photo.bin') == ['media', '2049', 'photo.bin']
    assert _path_parts('media-resume/2049/photo.bin') == [
        'media-resume', '2049', 'photo.bin',
    ]
    for invalid in ('../messages.jsonl', 'media/1/../../outside', '/etc/passwd',
                    'media/1/one/more', 'private.json'):
        with pytest.raises(TransferError, match='UNSAFE_PATH'):
            _path_parts(invalid)

    if os.geteuid() == 0:
        pytest.skip('descriptor unit test uses the current unprivileged identity')
    root = tmp_path / 'incoming'
    root.mkdir(mode=0o700)
    root.chmod(0o700)
    (root / '.transfer-incoming').mkdir(mode=0o700)
    descriptor = root / 'payload'
    descriptor.write_bytes(b'actual package bytes')
    descriptor.chmod(0o600)
    fd = os.open(descriptor, os.O_RDONLY | os.O_NOFOLLOW)
    target = root / 'target'
    target.mkdir(mode=0o700)
    target_fd = os.open(target, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        config = {
            'data_root': str(root), 'destination_root': str(target),
            'lock_path': str(root / 'transfer.lock'),
            'storage_limit_bytes': 1024**2, 'min_free_bytes': 0,
            'require_mount': False,
        }
        metadata = {'size_bytes': descriptor.stat().st_size, 'sha256': '0' * 64}
        with pytest.raises(TransferError, match='MEDIA_HASH_MISMATCH'):
            _copy_descriptor(
                target_fd, ['media', '2049', 'payload'], fd, metadata,
                exporter_uid=os.getuid(), remaining_bytes=1024, config=config,
            )
        assert not (target / 'media' / '2049' / 'payload').exists()
    finally:
        os.close(fd)
        os.close(target_fd)
