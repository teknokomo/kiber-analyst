"""Restricted descriptor-based Telegram export transfer service."""

from __future__ import annotations

import array
import contextlib
import errno
import fcntl
import hashlib
import json
import os
import re
import shutil
import socket
import stat
import struct
import sys
import threading
import time
import uuid
from pathlib import Path, PurePosixPath

from kiber_analyst.media_limits import MAX_TELEGRAM_EXPORT_BYTES
from kiber_analyst.telegram_source import parse_telegram_source, telegram_scope_directory

PACKET_MAX = 16 * 1024
TRANSFER_IDLE_TIMEOUT_SECONDS = 60
TRANSFER_PROGRESS_TIMEOUT_SECONDS = 120
TRANSFER_MAX_SESSION_SECONDS = 6 * 60 * 60
TRANSFER_HEARTBEAT_INTERVAL_SECONDS = 10
MAX_PACKAGE_FILES = 200_000
MAX_PACKAGE_BYTES = 64 * 1024**3
CONTROL_FILES = {'messages.jsonl', 'services.jsonl', 'manifest.json', 'services_manifest.json'}
PROJECT_RE = re.compile(r'[a-z0-9](?:[a-z0-9_-]{0,62})\Z')
SHA256_RE = re.compile(r'[0-9a-f]{64}\Z')
REQUEST_ID_RE = re.compile(r'[0-9a-f]{32}\Z')
REQUEST_MARKER = '.kiber-transfer-request.json'
REQUEST_LOCK = '.active.lock'


class TransferError(Exception):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def _fail(code: str):
    raise TransferError(code)


def _component(value: str) -> str:
    if (not isinstance(value, str) or not value or value in {'.', '..'}
            or '/' in value or '\\' in value or '\x00' in value
            or any(ord(char) < 32 or ord(char) == 127 for char in value)):
        _fail('UNSAFE_PATH')
    try:
        if len(os.fsencode(value)) > 255:
            _fail('UNSAFE_PATH')
    except UnicodeEncodeError:
        _fail('UNSAFE_PATH')
    return value


def _path_parts(value: object) -> list[str]:
    if not isinstance(value, str) or len(value.encode('utf-8', 'ignore')) > 1024:
        _fail('UNSAFE_PATH')
    parts = value.split('/')
    if not parts or any(_component(part) != part for part in parts):
        _fail('UNSAFE_PATH')
    if parts[0] in CONTROL_FILES:
        if len(parts) != 1:
            _fail('UNSAFE_PATH')
    elif parts[0] == 'media':
        if len(parts) != 3 or not re.fullmatch(r'[1-9][0-9]{0,18}', parts[1]):
            _fail('UNSAFE_PATH')
    elif parts[0] == 'media-resume':
        if len(parts) == 2:
            if parts[1] not in {'manifest.json', 'status.json'}:
                _fail('UNSAFE_PATH')
        elif len(parts) == 3:
            if not re.fullmatch(r'[1-9][0-9]{0,18}', parts[1]):
                _fail('UNSAFE_PATH')
        else:
            _fail('UNSAFE_PATH')
    else:
        _fail('UNSAFE_PATH')
    return parts


def _open_absolute_directory(path: str) -> int:
    if not isinstance(path, str) or not path.startswith('/') or '..' in PurePosixPath(path).parts:
        _fail('TRANSFER_CONFIG_INVALID')
    fd = os.open('/', os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        for name in path.split('/')[1:]:
            if not name:
                continue
            child = os.open(
                _component(name), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                dir_fd=fd,
            )
            previous, fd = fd, None
            try:
                os.close(previous)
            except BaseException:
                with contextlib.suppress(OSError):
                    os.close(child)
                raise
            fd = child
        return fd
    except BaseException:
        if fd is not None:
            with contextlib.suppress(OSError):
                os.close(fd)
        raise


def _private_directory(info: os.stat_result, *, uid: int) -> None:
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != uid
            or stat.S_IMODE(info.st_mode) != 0o700):
        _fail('UNSAFE_DIRECTORY')


def _mkdir_open(parent: int, name: str, *, uid: int) -> int:
    _component(name)
    try:
        os.mkdir(name, 0o700, dir_fd=parent)
        os.fsync(parent)
    except FileExistsError:
        pass
    fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                 dir_fd=parent)
    try:
        info = os.fstat(fd)
    except BaseException:
        with contextlib.suppress(OSError):
            os.close(fd)
        raise
    if stat.S_ISDIR(info.st_mode) and info.st_uid == uid and stat.S_IMODE(info.st_mode) == 0o700:
        return fd
    with contextlib.suppress(OSError):
        os.close(fd)
    _fail('UNSAFE_DIRECTORY')


def _send_packet(sock: socket.socket, payload: dict, fd: int | None = None, *,
                 nonblocking: bool = False) -> None:
    data = json.dumps(payload, separators=(',', ':'), sort_keys=True).encode('utf-8')
    if len(data) > PACKET_MAX:
        _fail('TRANSFER_REQUEST_TOO_LARGE')
    ancillary = [] if fd is None else [(
        socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array('i', [fd]),
    )]
    try:
        sent = sock.sendmsg(
            [data], ancillary, socket.MSG_DONTWAIT if nonblocking else 0,
        )
    except BlockingIOError:
        _fail('TRANSFER_SERVICE_BUSY')
    except OSError:
        _fail('TRANSFER_SERVICE_UNAVAILABLE')
    if sent != len(data):
        _fail('TRANSFER_PROTOCOL_ERROR')


def _receive_packet(sock: socket.socket, *, expect_fd: bool | None = False) -> tuple[dict, int | None]:
    ancillary_size = socket.CMSG_SPACE(array.array('i', [0]).itemsize * 2)
    descriptors: list[int] = []
    transferred_fd = None
    try:
        data, ancillary, flags, _address = sock.recvmsg(PACKET_MAX, ancillary_size)
    except TimeoutError:
        _fail('TRANSFER_IDLE_TIMEOUT')
    except OSError:
        _fail('TRANSFER_PROTOCOL_ERROR')
    try:
        malformed_control = False
        for level, kind, raw in ancillary:
            if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
                values = array.array('i')
                usable = len(raw) - (len(raw) % values.itemsize)
                if usable != len(raw):
                    malformed_control = True
                values.frombytes(raw[:usable])
                descriptors.extend(values)
        if (not data or flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC)
                or malformed_control or len(descriptors) > 1
                or (expect_fd is True and len(descriptors) != 1)
                or (expect_fd is False and descriptors)):
            _fail('TRANSFER_PROTOCOL_ERROR')
        payload = json.loads(data)
        if not isinstance(payload, dict):
            _fail('TRANSFER_PROTOCOL_ERROR')
        transferred_fd = descriptors.pop() if descriptors else None
        return payload, transferred_fd
    except (ValueError, UnicodeError):
        _fail('TRANSFER_PROTOCOL_ERROR')
    finally:
        for received in descriptors:
            with contextlib.suppress(OSError):
                os.close(received)


def _response(sock: socket.socket, *, ok: bool, send_lock=None,
               nonblocking: bool = False, **fields) -> bool:
    safe = {'ok': bool(ok)}
    if ok:
        safe.update(fields)
    else:
        code = fields.get('error_code')
        safe['error_code'] = code if isinstance(code, str) and re.fullmatch(
            r'[A-Z][A-Z0-9_]{1,80}', code,
        ) else 'TRANSFER_FAILED'
    data = json.dumps(safe, separators=(',', ':'), sort_keys=True).encode()
    if len(data) > PACKET_MAX:
        data = b'{"error_code":"TRANSFER_RESPONSE_TOO_LARGE","ok":false}'
    lock = send_lock or contextlib.nullcontext()
    with lock:
        try:
            sock.send(data, socket.MSG_DONTWAIT if nonblocking else 0)
        except BlockingIOError:
            return False
        except OSError:
            return False
    return True


def _digest_fd(fd: int, *, maximum: int) -> tuple[int, str]:
    before = os.fstat(fd)
    if (not stat.S_ISREG(before.st_mode) or before.st_nlink != 1
            or stat.S_IMODE(before.st_mode) != 0o600 or before.st_size > maximum):
        _fail('UNSAFE_FILE')
    digest = hashlib.sha256()
    total = 0
    os.lseek(fd, 0, os.SEEK_SET)
    while chunk := os.read(fd, 1024 * 1024):
        total += len(chunk)
        if total > maximum:
            _fail('FILE_TOO_LARGE')
        digest.update(chunk)
    after = os.fstat(fd)
    if ((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns)
            != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns)
            or total != before.st_size):
        _fail('SOURCE_FILE_CHANGED')
    return total, digest.hexdigest()


def _walk_export(fd: int, *, uid: int):
    """Yield open descriptors for only the public export control/media tree."""
    def visit(directory_fd: int, prefix: tuple[str, ...]):
        for name in sorted(os.listdir(directory_fd)):
            _component(name)
            path = (*prefix, name)
            relative = '/'.join(path)
            info = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
            if stat.S_ISDIR(info.st_mode):
                if path == ('.pages',):
                    child = os.open(
                        name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                        dir_fd=directory_fd,
                    )
                    try:
                        _private_directory(os.fstat(child), uid=uid)
                    finally:
                        os.close(child)
                    continue
                if len(path) == 1 and path[0] not in {'media', 'media-resume'}:
                    _fail('UNSAFE_PATH')
                if len(path) == 2 and not re.fullmatch(r'[1-9][0-9]{0,18}', name):
                    _fail('UNSAFE_PATH')
                if len(path) > 2:
                    _fail('UNSAFE_PATH')
                child = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                                dir_fd=directory_fd)
                try:
                    _private_directory(os.fstat(child), uid=uid)
                    yield from visit(child, path)
                finally:
                    os.close(child)
                continue
            _path_parts(relative)
            if not stat.S_ISREG(info.st_mode):
                _fail('UNSAFE_FILE')
            file_fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC,
                              dir_fd=directory_fd)
            try:
                actual = os.fstat(file_fd)
                if (actual.st_uid != uid or actual.st_nlink != 1
                        or stat.S_IMODE(actual.st_mode) != 0o600):
                    _fail('UNSAFE_FILE')
                size, digest = _digest_fd(file_fd, maximum=MAX_TELEGRAM_EXPORT_BYTES)
                yield relative, file_fd, size, digest
            except BaseException:
                os.close(file_fd)
                raise
            else:
                os.close(file_fd)

    _private_directory(os.fstat(fd), uid=uid)
    yield from visit(fd, ())


def client_call(config: dict, action: str, source_id: str, *, project: str | None = None,
                source_dir=None) -> dict:
    """Call the restricted importer service, optionally streaming a package by fd."""
    if (action not in {'budget', 'copy', 'status'}
            or parse_telegram_source(source_id) is None
            or not isinstance(config, dict)
            or not isinstance(config.get('transfer_socket'), str)):
        _fail('TRANSFER_CONFIG_INVALID')
    if action in {'copy', 'status'} and (
            not isinstance(project, str) or PROJECT_RE.fullmatch(project) is None):
        _fail('PROJECT_REQUIRED')
    if (action == 'copy') != (source_dir is not None):
        _fail('TRANSFER_REQUEST_INVALID')
    socket_path = config['transfer_socket']
    if (not socket_path.startswith('/') or '..' in PurePosixPath(socket_path).parts
            or '\x00' in socket_path):
        _fail('TRANSFER_CONFIG_INVALID')
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET | socket.SOCK_CLOEXEC)
    sock.settimeout(TRANSFER_IDLE_TIMEOUT_SECONDS)
    send_lock = threading.Lock()
    heartbeat_stop = threading.Event()
    heartbeat_thread = None

    def send(payload, fd=None, *, nonblocking=False):
        with send_lock:
            _send_packet(sock, payload, fd=fd, nonblocking=nonblocking)

    def keepalive():
        while not heartbeat_stop.wait(TRANSFER_HEARTBEAT_INTERVAL_SECONDS):
            try:
                send({'type': 'heartbeat'}, nonblocking=True)
            except TransferError:
                return

    def receive_response():
        while True:
            response, received_fd = _receive_packet(sock)
            if received_fd is not None:
                os.close(received_fd)
            if response.get('ok') is True and response.get('progress') is True:
                continue
            return response

    try:
        sock.connect(socket_path)
        send({
            'version': 1, 'action': action, 'source_id': source_id, 'project': project,
        })
        response = receive_response()
        if not response.get('ok'):
            _fail(str(response.get('error_code', 'TRANSFER_FAILED')))
        if action == 'copy':
            heartbeat_thread = threading.Thread(target=keepalive, daemon=True)
            heartbeat_thread.start()
            count = 0
            for relative, file_fd, size, digest in _walk_export(source_dir.fd, uid=os.geteuid()):
                send({
                    'type': 'file', 'path': relative, 'size_bytes': size, 'sha256': digest,
                }, fd=file_fd)
                ack = receive_response()
                if not ack.get('ok') or ack.get('received') is not True:
                    _fail(str(ack.get('error_code', 'TRANSFER_FAILED')))
                count += 1
                if count > MAX_PACKAGE_FILES:
                    _fail('TRANSFER_TOO_MANY_FILES')
            heartbeat_stop.set()
            if heartbeat_thread is not None:
                # The server sends progress packets while publishing; stop
                # client heartbeats before `end` so they cannot race the final reply.
                heartbeat_thread.join()
                heartbeat_thread = None
            send({'type': 'end', 'file_count': count})
            response = receive_response()
            if (not response.get('ok') or response.get('progress')
                    or response.get('received')):
                _fail(str(response.get('error_code', 'TRANSFER_FAILED')))
        return response
    except TransferError:
        raise
    except (OSError, TimeoutError):
        _fail('TRANSFER_SERVICE_UNAVAILABLE')
    finally:
        heartbeat_stop.set()
        if heartbeat_thread is not None:
            heartbeat_thread.join()
        sock.close()


def load_config(path: str) -> dict:
    if (not isinstance(path, str) or not path.startswith('/')
            or '..' in PurePosixPath(path).parts):
        _fail('TRANSFER_CONFIG_INVALID')
    parent_path, name = path.rsplit('/', 1)
    parent = _open_absolute_directory(parent_path or '/')
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=parent)
        try:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                    or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o600):
                _fail('TRANSFER_CONFIG_INVALID')
            raw = os.read(fd, 32 * 1024 + 1)
        finally:
            os.close(fd)
    finally:
        os.close(parent)
    if len(raw) > 32 * 1024:
        _fail('TRANSFER_CONFIG_INVALID')
    try:
        config = json.loads(raw)
    except (ValueError, UnicodeError):
        _fail('TRANSFER_CONFIG_INVALID')
    expected = {
        'version', 'socket_path', 'socket_gid', 'allowed_export_uids', 'data_root',
        'destination_root', 'broker_socket', 'storage_limit_bytes', 'min_free_bytes',
        'expected_data_uuid', 'require_mount', 'lock_path',
    }
    if not isinstance(config, dict) or set(config) != expected or config.get('version') != 1:
        _fail('TRANSFER_CONFIG_INVALID')
    for key in {'socket_path', 'data_root', 'destination_root', 'broker_socket', 'lock_path'}:
        value = config.get(key)
        if (not isinstance(value, str) or not value.startswith('/')
                or '\x00' in value or '..' in PurePosixPath(value).parts):
            _fail('TRANSFER_CONFIG_INVALID')
    if (type(config['socket_gid']) is not int or config['socket_gid'] < 0
            or not isinstance(config['allowed_export_uids'], list)
            or not config['allowed_export_uids']
            or any(type(uid) is not int or uid <= 0 or uid == os.geteuid()
                   for uid in config['allowed_export_uids'])
            or len(set(config['allowed_export_uids'])) != len(config['allowed_export_uids'])
            or type(config['storage_limit_bytes']) is not int
            or not 1024**2 <= config['storage_limit_bytes'] <= 1024**4
            or type(config['min_free_bytes']) is not int
            or not 0 <= config['min_free_bytes'] < config['storage_limit_bytes']
            or type(config['require_mount']) is not bool):
        _fail('TRANSFER_CONFIG_INVALID')
    expected_uuid = config['expected_data_uuid']
    if expected_uuid is not None and (
            not isinstance(expected_uuid, str)
            or not re.fullmatch(r'[0-9a-fA-F-]{36}', expected_uuid)):
        _fail('TRANSFER_CONFIG_INVALID')
    return config


def _broker_call(config: dict, command: str, *args) -> dict:
    if command not in {'project-list', 'source-add'} or any(
            not isinstance(arg, str) or len(arg) > 180 for arg in args):
        _fail('BROKER_REQUEST_INVALID')
    client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM | socket.SOCK_CLOEXEC)
    client.settimeout(30)
    try:
        client.connect(config['broker_socket'])
        client.sendall((json.dumps([command, *args]) + '\n').encode())
        with client.makefile('rb') as stream:
            raw = stream.readline(64 * 1024 + 1)
        if len(raw) > 64 * 1024 or not raw.endswith(b'\n'):
            _fail('BROKER_RESPONSE_INVALID')
        response = json.loads(raw)
    except TransferError:
        raise
    except (OSError, ValueError, UnicodeError, TimeoutError):
        _fail('BROKER_UNAVAILABLE')
    finally:
        client.close()
    if not isinstance(response, dict) or response.get('ok') is not True:
        code = response.get('error_code') if isinstance(response, dict) else None
        if not isinstance(code, str) or not re.fullmatch(r'[A-Z][A-Z0-9_]{1,80}', code):
            code = 'BROKER_OPERATION_FAILED'
        _fail(code)
    return response


def _require_project(config: dict, project: str) -> None:
    if not isinstance(project, str) or PROJECT_RE.fullmatch(project) is None:
        _fail('INVALID_PROJECT')
    projects = _broker_call(config, 'project-list').get('projects')
    if not isinstance(projects, list) or not any(
            isinstance(item, dict) and item.get('slug') == project for item in projects):
        _fail('PROJECT_NOT_ALLOWED')


def _tree_bytes(root_fd: int) -> int:
    total = 0
    for name in os.listdir(root_fd):
        info = os.stat(name, dir_fd=root_fd, follow_symlinks=False)
        if stat.S_ISDIR(info.st_mode):
            child = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=root_fd)
            try:
                _private_directory(os.fstat(child), uid=os.geteuid())
                total += _tree_bytes(child)
            finally:
                os.close(child)
        elif (stat.S_ISREG(info.st_mode) and info.st_nlink == 1
              and info.st_uid == os.geteuid()):
            total += info.st_size
        else:
            _fail('UNSAFE_STORAGE_ENTRY')
    return total


def _open_incoming_directory(config: dict) -> int:
    """Open or safely create the service's private incoming directory."""
    _check_data_mount(config)
    data_fd = _open_absolute_directory(config['data_root'])
    try:
        _private_directory(os.fstat(data_fd), uid=os.geteuid())
        mount_device = config.get('_mount_device')
        if config.get('require_mount') and os.fstat(data_fd).st_dev != mount_device:
            _fail('DATA_DISK_UUID_MISMATCH')
        try:
            os.mkdir('.transfer-incoming', 0o700, dir_fd=data_fd)
            os.fsync(data_fd)
        except FileExistsError:
            pass
        except OSError:
            _fail('TRANSFER_STORAGE_UNAVAILABLE')
        try:
            incoming_fd = os.open(
                '.transfer-incoming',
                os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                dir_fd=data_fd,
            )
        except OSError:
            _fail('TRANSFER_STORAGE_UNAVAILABLE')
        try:
            _private_directory(os.fstat(incoming_fd), uid=os.geteuid())
        except BaseException:
            with contextlib.suppress(OSError):
                os.close(incoming_fd)
            raise
        return incoming_fd
    finally:
        os.close(data_fd)


def _check_storage(config: dict, additional_bytes: int = 0) -> None:
    if config.get('require_mount'):
        mount_device = config.get('_mount_device')
        mounted = os.path.ismount(config['data_root'])
        try:
            current_device = os.stat(config['data_root'], follow_symlinks=False).st_dev
        except OSError:
            _fail('DATA_DISK_CHECK_FAILED')
        if not mounted or (mount_device is not None and current_device != mount_device):
            _fail('DATA_DISK_NOT_MOUNTED' if not mounted
                  else 'DATA_DISK_UUID_MISMATCH')
    data_fd = _open_absolute_directory(config['data_root'])
    destination_fd = _open_absolute_directory(config['destination_root'])
    try:
        _private_directory(os.fstat(data_fd), uid=os.geteuid())
        _private_directory(os.fstat(destination_fd), uid=os.geteuid())
        incoming_fd = _open_incoming_directory(config)
        try:
            _private_directory(os.fstat(incoming_fd), uid=os.geteuid())
        finally:
            os.close(incoming_fd)
        stats = os.fstatvfs(data_fd)
        free = stats.f_bavail * stats.f_frsize
        used = config.get('_quota_used_bytes')
        if type(used) is not int or used < 0:
            _available, free, used = _storage_budget(config)
            config['_quota_used_bytes'] = used
        if (used + additional_bytes > config['storage_limit_bytes']
                or free - additional_bytes < config['min_free_bytes']):
            _fail('INSUFFICIENT_SHARED_STORAGE')
    finally:
        os.close(data_fd)
        os.close(destination_fd)


def _storage_budget(config: dict) -> tuple[int, int, int]:
    data_fd = _open_absolute_directory(config['data_root'])
    destination_fd = _open_absolute_directory(config['destination_root'])
    try:
        incoming_fd = _open_incoming_directory(config)
        try:
            used = _tree_bytes(destination_fd) + _tree_bytes(incoming_fd)
        finally:
            os.close(incoming_fd)
        stats = os.fstatvfs(data_fd)
        free = stats.f_bavail * stats.f_frsize
        available = max(0, min(config['storage_limit_bytes'] - used,
                               free - config['min_free_bytes']))
        return available, free, used
    finally:
        os.close(data_fd)
        os.close(destination_fd)


def _reconcile_storage(config: dict) -> tuple[int, int]:
    """Refresh the per-process quota counter from disk at transfer boundaries."""
    _available, free, used = _storage_budget(config)
    config['_quota_used_bytes'] = used
    return used, free


def _copy_descriptor(root_fd: int, path_parts: list[str], fd: int, metadata: dict,
                     *, exporter_uid: int, remaining_bytes: int, config: dict) -> int:
    info = os.fstat(fd)
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != exporter_uid
            or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600):
        _fail('UNSAFE_FILE')
    size = metadata.get('size_bytes')
    digest = metadata.get('sha256')
    if (type(size) is not int or size != info.st_size
            or not 0 <= size <= MAX_TELEGRAM_EXPORT_BYTES
            or not isinstance(digest, str) or SHA256_RE.fullmatch(digest) is None
            or size > remaining_bytes):
        _fail('TRANSFER_PACKAGE_INVALID')
    parent = root_fd
    owned_fds = []
    for component in path_parts[:-1]:
        child = _mkdir_open(parent, component, uid=os.geteuid())
        owned_fds.append(child)
        parent = child
    name = _component(path_parts[-1])
    out = None
    total = 0
    calculated = hashlib.sha256()
    before = os.fstat(fd)
    try:
        with _exclusive_service_lock(config):
            _check_storage(config, size)
            out = os.open(
                name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
                0o600, dir_fd=parent,
            )
            try:
                if size:
                    os.posix_fallocate(out, 0, size)
            except OSError as exc:
                if exc.errno in {errno.ENOSPC, errno.EDQUOT}:
                    _fail('INSUFFICIENT_SHARED_STORAGE')
                _fail('STORAGE_RESERVATION_FAILED')
            config['_quota_used_bytes'] = config.get('_quota_used_bytes', 0) + size
        os.lseek(fd, 0, os.SEEK_SET)
        os.lseek(out, 0, os.SEEK_SET)
        while chunk := os.read(fd, 1024 * 1024):
            total += len(chunk)
            if total > size:
                _fail('TRANSFER_PACKAGE_INVALID')
            calculated.update(chunk)
            view = memoryview(chunk)
            while view:
                written = os.write(out, view)
                view = view[written:]
        after = os.fstat(fd)
        if ((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns)
                != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns)
                or total != size or calculated.hexdigest() != digest):
            _fail('MEDIA_HASH_MISMATCH')
        os.ftruncate(out, size)
        os.fchmod(out, 0o600)
        os.fsync(out)
        os.fsync(parent)
    except BaseException:
        if out is not None:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(name, dir_fd=parent)
        raise
    finally:
        if out is not None:
            os.close(out)
        for child in reversed(owned_fds):
            os.close(child)
    return size


def _publisher_config(config: dict, request_dir: Path, *,
                      storage_limit_bytes: int | None = None) -> str:
    from kiber_analyst.telegram_publisher import MAX_STORAGE_BYTES

    if storage_limit_bytes is None:
        storage_limit_bytes = config['storage_limit_bytes']
    if not 1024**2 <= storage_limit_bytes <= MAX_STORAGE_BYTES:
        _fail('TRANSFER_CONFIG_INVALID')
    export_path = request_dir / 'export-config.json'
    publisher_path = request_dir / 'publisher-config.json'
    export_path.write_text(json.dumps({
        'storage_limit_bytes': storage_limit_bytes,
        'min_free_bytes': config['min_free_bytes'],
    }, sort_keys=True) + '\n', encoding='utf-8')
    os.chmod(export_path, 0o640)
    values = {
        'version': 1, 'data_root': config['data_root'],
        'source_root': str(request_dir / 'exports'),
        'destination_root': config['destination_root'],
        'export_config': str(export_path), 'lock_path': str(request_dir / 'publisher.lock'),
        'expected_data_uuid': config['expected_data_uuid'],
        'require_mount': config['require_mount'],
        'storage_limit_bytes': storage_limit_bytes,
        'min_free_bytes': config['min_free_bytes'],
        'source_uid': os.geteuid(), 'source_gid': os.getegid(),
        'destination_uid': os.geteuid(), 'destination_gid': os.getegid(),
    }
    publisher_path.write_text(json.dumps(values, sort_keys=True) + '\n', encoding='utf-8')
    os.chmod(publisher_path, 0o600)
    return str(publisher_path)


def _publisher_handle(action: str, source_id: str, config_path: str) -> dict:
    from kiber_analyst import telegram_publisher

    try:
        return telegram_publisher.handle(action, source_id, config_path=config_path)
    except telegram_publisher.TransferError as exc:
        if re.fullmatch(r'[A-Z][A-Z0-9_]{1,80}', exc.code):
            _fail(exc.code)
        _fail('PUBLISHER_OPERATION_FAILED')


@contextlib.contextmanager
def _exclusive_service_lock(config: dict, *, blocking: bool = True):
    parent_path, name = config['lock_path'].rsplit('/', 1)
    parent = _open_absolute_directory(parent_path or '/')
    try:
        fd = os.open(name, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC,
                     0o600, dir_fd=parent)
        try:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                    or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o600):
                _fail('TRANSFER_LOCK_UNSAFE')
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
            except BlockingIOError:
                _fail('TRANSFER_BUSY')
            yield
        finally:
            os.close(fd)
    finally:
        os.close(parent)


@contextlib.contextmanager
def _source_service_lock(config: dict, source_id: str):
    """Serialize publication for one source without blocking unrelated status or copies."""
    parent_path, name = config['lock_path'].rsplit('/', 1)
    scoped_name = f"{name}.source-{hashlib.sha256(source_id.encode()).hexdigest()}"
    parent = _open_absolute_directory(parent_path or '/')
    try:
        fd = os.open(scoped_name, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC,
                     0o600, dir_fd=parent)
        try:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                    or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o600):
                _fail('TRANSFER_LOCK_UNSAFE')
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                _fail('TRANSFER_BUSY')
            yield
        finally:
            os.close(fd)
    finally:
        os.close(parent)


def _check_data_mount(config: dict) -> None:
    if not config['require_mount']:
        return
    from kiber_analyst import telegram_publisher

    try:
        telegram_publisher._check_mount({
            'require_mount': True, 'data_root': config['data_root'],
            'expected_data_uuid': config['expected_data_uuid'],
        })
    except telegram_publisher.TransferError as exc:
        _fail(exc.code)
    try:
        config['_mount_device'] = os.stat(
            config['data_root'], follow_symlinks=False,
        ).st_dev
    except OSError:
        _fail('DATA_DISK_CHECK_FAILED')


def _request_service_id(config: dict) -> str:
    identity = '\0'.join((config['data_root'], config['destination_root'],
                          config['lock_path'], config['socket_path']))
    return hashlib.sha256(identity.encode()).hexdigest()


def _request_marker(request_fd: int, request_id: str, config: dict) -> bool:
    try:
        marker_fd = os.open(
            REQUEST_MARKER, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC,
            dir_fd=request_fd,
        )
    except OSError:
        return False
    try:
        info = os.fstat(marker_fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_size > 1024):
            return False
        raw = os.read(marker_fd, 1025)
    finally:
        os.close(marker_fd)
    try:
        marker = json.loads(raw)
    except (ValueError, UnicodeError):
        return False
    return marker == {
        'version': 1, 'request_id': request_id,
        'service_id': _request_service_id(config),
    }


def _new_request_dir(config: dict) -> tuple[int, int, str, Path, int]:
    incoming_path = os.path.join(config['data_root'], '.transfer-incoming')
    request_id = uuid.uuid4().hex
    incoming_fd = _open_incoming_directory(config)
    request_fd = None
    active_fd = None
    try:
        request_fd = _mkdir_open(incoming_fd, request_id, uid=os.geteuid())
        request_dir = Path(incoming_path) / request_id
        active_fd = os.open(
            REQUEST_LOCK,
            os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
            0o600, dir_fd=request_fd,
        )
        active_info = os.fstat(active_fd)
        if (not stat.S_ISREG(active_info.st_mode) or active_info.st_nlink != 1
                or active_info.st_uid != os.geteuid()
                or stat.S_IMODE(active_info.st_mode) != 0o600):
            _fail('TRANSFER_REQUEST_DIRECTORY_UNSAFE')
        fcntl.flock(active_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        marker = json.dumps({
            'version': 1, 'request_id': request_id,
            'service_id': _request_service_id(config),
        }, sort_keys=True, separators=(',', ':')).encode()
        marker_fd = os.open(
            REQUEST_MARKER,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
            0o600, dir_fd=request_fd,
        )
        try:
            view = memoryview(marker)
            while view:
                view = view[os.write(marker_fd, view):]
            os.fsync(marker_fd)
        finally:
            os.close(marker_fd)
        exports_fd = _mkdir_open(request_fd, 'exports', uid=os.geteuid())
        os.close(exports_fd)
        os.fsync(request_fd)
        return incoming_fd, request_fd, request_id, request_dir, active_fd
    except BaseException:
        if active_fd is not None:
            with contextlib.suppress(OSError):
                os.close(active_fd)
        if request_fd is not None:
            request_fd_to_close, request_fd = request_fd, None
            with contextlib.suppress(OSError):
                os.close(request_fd_to_close)
            with contextlib.suppress(OSError):
                shutil.rmtree(Path(incoming_path) / request_id)
                os.fsync(incoming_fd)
        with contextlib.suppress(OSError):
            os.close(incoming_fd)
        raise


def _finish_request_dir(incoming_fd: int, request_fd: int, request_id: str,
                        request_dir: Path, active_fd: int, config: dict) -> None:
    """Clean a request tree without waiting behind another publisher's quota lock."""
    try:
        with _exclusive_service_lock(config, blocking=False):
            _remove_request_dir(
                incoming_fd, request_fd, request_id, request_dir, active_fd, config,
            )
            _reconcile_storage(config)
    except TransferError as exc:
        if exc.code != 'TRANSFER_BUSY':
            raise
        # Keep the marked tree for verified recovery and force the next writer
        # to rescan quota while holding the lock.
        config['_quota_used_bytes'] = None
        config['_recovery_required'] = config.get('_recovery_required', 0) + 1
        for fd in (request_fd, active_fd):
            with contextlib.suppress(OSError):
                os.close(fd)


def _remove_request_dir(incoming_fd: int, request_fd: int, request_id: str,
                       request_dir: Path, active_fd: int, config: dict) -> None:
    request_fd_owned = request_fd
    active_fd_owned = active_fd
    try:
        info = os.stat(request_id, dir_fd=incoming_fd, follow_symlinks=False)
        _private_directory(info, uid=os.geteuid())
        if not _request_marker(request_fd_owned, request_id, config):
            _fail('TRANSFER_RECOVERY_REQUIRED')
        request_fd_to_close, request_fd_owned = request_fd_owned, None
        os.close(request_fd_to_close)
        shutil.rmtree(request_dir)
        os.fsync(incoming_fd)
    finally:
        for fd in (request_fd_owned, active_fd_owned):
            if fd is not None:
                with contextlib.suppress(OSError):
                    os.close(fd)


def _recover_abandoned_requests(config: dict, *, blocking: bool = True) -> tuple[int, int]:
    """Remove only marked request trees whose per-request lock is no longer held."""
    recovered = 0
    unresolved = 0
    try:
        with _exclusive_service_lock(config, blocking=blocking):
            incoming_fd = _open_incoming_directory(config)
            try:
                incoming_path = os.path.join(config['data_root'], '.transfer-incoming')
                for request_id in sorted(os.listdir(incoming_fd)):
                    if REQUEST_ID_RE.fullmatch(request_id) is None:
                        unresolved += 1
                        continue
                    request_fd = active_fd = None
                    try:
                        request_fd = os.open(
                            request_id,
                            os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                            dir_fd=incoming_fd,
                        )
                        _private_directory(os.fstat(request_fd), uid=os.geteuid())
                        if not _request_marker(request_fd, request_id, config):
                            unresolved += 1
                            continue
                        active_fd = os.open(
                            REQUEST_LOCK, os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC,
                            dir_fd=request_fd,
                        )
                        lock_info = os.fstat(active_fd)
                        if (not stat.S_ISREG(lock_info.st_mode) or lock_info.st_nlink != 1
                                or lock_info.st_uid != os.geteuid()
                                or stat.S_IMODE(lock_info.st_mode) != 0o600):
                            unresolved += 1
                            continue
                        try:
                            fcntl.flock(active_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        except BlockingIOError:
                            continue
                        owned_request_fd, owned_active_fd = request_fd, active_fd
                        request_fd = active_fd = None
                        _remove_request_dir(
                            incoming_fd, owned_request_fd, request_id,
                            Path(incoming_path) / request_id, owned_active_fd, config,
                        )
                        recovered += 1
                    except (OSError, TransferError):
                        unresolved += 1
                    finally:
                        if request_fd is not None:
                            os.close(request_fd)
                        if active_fd is not None:
                            os.close(active_fd)
                _reconcile_storage(config)
            finally:
                os.close(incoming_fd)
    except TransferError as exc:
        if exc.code == 'TRANSFER_BUSY' and not blocking:
            config['_recovery_required'] = 0
            return 0, 0
        raise
    config['_recovered_requests'] = recovered
    config['_recovery_required'] = unresolved
    return recovered, unresolved


def _publisher_action(config: dict, action: str, source_id: str, project: str | None = None) -> dict:
    incoming_fd, request_fd, request_id, request_dir, active_fd = _new_request_dir(config)
    try:
        publisher_config = _publisher_config(config, request_dir)
        if action in {'copy', 'status'}:
            _require_project(config, project)
        result = _publisher_handle(
            {'copy': 'copy', 'status': 'status', 'budget': 'budget'}[action],
            source_id, publisher_config,
        )
        if action == 'budget':
            with _exclusive_service_lock(config, blocking=False):
                available, free, used = _storage_budget(config)
            from kiber_analyst.telegram_publisher import MAX_FILE_BYTES

            result.update(
                available_bytes=available, free_bytes=free, used_bytes=used,
                max_file_bytes=min(MAX_FILE_BYTES, available),
                recovery_required=config.get('_recovery_required', 0),
            )
        else:
            result.setdefault('recovery_required', config.get('_recovery_required', 0))
        if action == 'copy':
            registration = _broker_call(config, 'source-add', source_id, project)
            if registration.get('registered') is not True:
                _fail('SOURCE_REGISTRATION_FAILED')
            result.update(registered=True, project=project)
        return result
    finally:
        try:
            _finish_request_dir(
                incoming_fd, request_fd, request_id, request_dir, active_fd, config,
            )
        finally:
            os.close(incoming_fd)


def _receive_publish_register(connection: socket.socket, config: dict, uid: int,
                              source_id: str, project: str,
                              parsed: tuple[str, int | None], *, send_lock=None) -> dict:
    chat, topic = parsed
    scope = telegram_scope_directory(topic)
    session_deadline = time.monotonic() + TRANSFER_MAX_SESSION_SECONDS
    incoming_fd, request_fd, request_id, request_dir, active_fd = _new_request_dir(config)
    try:
        with _exclusive_service_lock(config):
            _reconcile_storage(config)
        exports_fd = os.open('exports', os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                             dir_fd=request_fd)
        try:
            chat_fd = _mkdir_open(exports_fd, chat, uid=os.geteuid())
            try:
                topic_fd = _mkdir_open(chat_fd, scope, uid=os.geteuid())
            finally:
                os.close(chat_fd)
        finally:
            os.close(exports_fd)
        remaining = MAX_PACKAGE_BYTES
        total_bytes = 0
        count = 0
        received_names = set()
        progress_deadline = min(
            session_deadline,
            time.monotonic() + TRANSFER_PROGRESS_TIMEOUT_SECONDS,
        )
        try:
            while True:
                now = time.monotonic()
                remaining_session = session_deadline - now
                remaining_progress = progress_deadline - now
                if remaining_session <= 0:
                    _fail('TRANSFER_SESSION_TIMEOUT')
                if remaining_progress <= 0:
                    _fail('TRANSFER_IDLE_TIMEOUT')
                remaining_seconds = min(remaining_session, remaining_progress)
                connection.settimeout(min(TRANSFER_IDLE_TIMEOUT_SECONDS, remaining_seconds))
                try:
                    item, file_fd = _receive_packet(connection, expect_fd=None)
                except TransferError as exc:
                    now = time.monotonic()
                    if exc.code == 'TRANSFER_IDLE_TIMEOUT' and now >= session_deadline:
                        _fail('TRANSFER_SESSION_TIMEOUT')
                    if exc.code == 'TRANSFER_IDLE_TIMEOUT' and now >= progress_deadline:
                        _fail('TRANSFER_IDLE_TIMEOUT')
                    raise
                try:
                    now = time.monotonic()
                    if now >= session_deadline:
                        _fail('TRANSFER_SESSION_TIMEOUT')
                    if now >= progress_deadline:
                        _fail('TRANSFER_IDLE_TIMEOUT')
                    if item.get('type') == 'end':
                        if file_fd is not None:
                            _fail('TRANSFER_PROTOCOL_ERROR')
                        file_fd = None
                        if item.get('file_count') != count:
                            _fail('TRANSFER_PACKAGE_INVALID')
                        break
                    if item.get('type') == 'heartbeat' and file_fd is None:
                        _response(connection, ok=True, send_lock=send_lock, progress=True)
                        continue
                    if file_fd is None:
                        _fail('TRANSFER_PROTOCOL_ERROR')
                    if item.get('type') != 'file':
                        _fail('TRANSFER_PROTOCOL_ERROR')
                    path_parts = _path_parts(item.get('path'))
                    relative = '/'.join(path_parts)
                    if relative in received_names:
                        _fail('TRANSFER_PACKAGE_INVALID')
                    size = _copy_descriptor(
                        topic_fd, path_parts, file_fd, item, exporter_uid=uid,
                        remaining_bytes=remaining, config=config,
                    )
                    remaining -= size
                    total_bytes += size
                    count += 1
                    if count > MAX_PACKAGE_FILES or total_bytes > MAX_PACKAGE_BYTES:
                        _fail('TRANSFER_PACKAGE_TOO_LARGE')
                    received_names.add(relative)
                    _response(connection, ok=True, send_lock=send_lock, received=True)
                    progress_deadline = min(
                        session_deadline,
                        time.monotonic() + TRANSFER_PROGRESS_TIMEOUT_SECONDS,
                    )
                finally:
                    if file_fd is not None:
                        os.close(file_fd)
            if not CONTROL_FILES.issubset(received_names):
                _fail('TRANSFER_PACKAGE_INCOMPLETE')
        finally:
            os.close(topic_fd)

        # Keep the shared quota stable while the atomic publisher stages and
        # swaps this package. Other requests may receive and reserve files
        # concurrently, but cannot add bytes until this bounded publish step
        # has finished. Their already-reserved bytes reduce this publisher's
        # effective storage ceiling.
        with _exclusive_service_lock(config):
            _reconcile_storage(config)
            incoming_used = _tree_bytes(incoming_fd)
            other_incoming = max(0, incoming_used - total_bytes)
            effective_limit = config['storage_limit_bytes'] - other_incoming
            if (effective_limit < 1024**2
                    or config['min_free_bytes'] >= effective_limit):
                _fail('INSUFFICIENT_SHARED_STORAGE')
            publisher_config = _publisher_config(
                config, request_dir, storage_limit_bytes=effective_limit,
            )
            result = _publisher_handle('copy', source_id, publisher_config)
            registration = _broker_call(config, 'source-add', source_id, project)
            if registration.get('registered') is not True:
                _fail('SOURCE_REGISTRATION_FAILED')
            result.update(registered=True, project=project)
            return result
    finally:
        try:
            _finish_request_dir(
                incoming_fd, request_fd, request_id, request_dir, active_fd, config,
            )
        finally:
            os.close(incoming_fd)


def _handle_connection(connection: socket.socket, config: dict) -> None:
    allowed = False
    uid = None
    heartbeat_stop = None
    heartbeat_thread = None
    send_lock = threading.Lock()

    def stop_progress() -> None:
        nonlocal heartbeat_thread
        if heartbeat_stop is not None:
            heartbeat_stop.set()
        if heartbeat_thread is not None:
            heartbeat_thread.join()
            heartbeat_thread = None

    try:
        connection.settimeout(TRANSFER_IDLE_TIMEOUT_SECONDS)
        _pid, uid, _gid = struct.unpack('3i', connection.getsockopt(
            socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize('3i'),
        ))
        if uid not in config['allowed_export_uids']:
            _fail('PEER_NOT_ALLOWED')
        allowed = True
        request, unexpected_fd = _receive_packet(connection)
        if unexpected_fd is not None:
            os.close(unexpected_fd)
            _fail('TRANSFER_PROTOCOL_ERROR')
        action, source_id, project = request.get('action'), request.get('source_id'), request.get('project')
        parsed = parse_telegram_source(source_id) if isinstance(source_id, str) else None
        if (request.get('version') != 1 or action not in {'budget', 'copy', 'status'}
                or parsed is None):
            _fail('TRANSFER_REQUEST_INVALID')
        if action in {'copy', 'status'}:
            _require_project(config, project)
        if action != 'copy':
            result = _publisher_action(config, action, source_id, project)
            result.setdefault('source_id', source_id)
            _response(connection, ok=True, **result)
            return
        _check_data_mount(config)
        # The streaming copy protocol needs an acknowledgement before the
        # exporter starts sending file descriptors. Read-only budget/status
        # requests have a single response; sending this acknowledgement for
        # them made clients mistake it for the operation result.
        _response(connection, ok=True, send_lock=send_lock, ready=True)
        heartbeat_stop = threading.Event()

        def progress():
            while not heartbeat_stop.wait(TRANSFER_HEARTBEAT_INTERVAL_SECONDS):
                _response(connection, ok=True, send_lock=send_lock,
                          nonblocking=True, progress=True)

        heartbeat_thread = threading.Thread(target=progress, daemon=False)
        heartbeat_thread.start()
        with _source_service_lock(config, source_id):
            result = _receive_publish_register(
                connection, config, uid, source_id, project, parsed, send_lock=send_lock,
            )
        stop_progress()
        result.setdefault('source_id', source_id)
        _response(connection, ok=True, send_lock=send_lock, **result)
    except TransferError as exc:
        stop_progress()
        if allowed:
            _response(connection, ok=False, send_lock=send_lock, error_code=exc.code)
    except Exception:  # noqa: BLE001 - no paths or payloads cross the socket.
        stop_progress()
        if allowed:
            _response(connection, ok=False, send_lock=send_lock,
                      error_code='TRANSFER_FAILED')


def _unlink_bound_socket(parent_fd: int, name: str,
                         identity: tuple[int, int] | None) -> bool:
    if identity is None:
        return False
    try:
        current = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    except FileNotFoundError:
        return False
    if (not stat.S_ISSOCK(current.st_mode) or current.st_uid != os.geteuid()
            or (current.st_dev, current.st_ino) != identity):
        return False
    os.unlink(name, dir_fd=parent_fd)
    os.fsync(parent_fd)
    return True


def serve(config: dict) -> None:
    if os.geteuid() == 0:
        _fail('ROOT_EXECUTION_FORBIDDEN')
    _check_data_mount(config)
    incoming_fd = _open_incoming_directory(config)
    os.close(incoming_fd)
    _recover_abandoned_requests(config)

    parent_path, name = config['socket_path'].rsplit('/', 1)
    parent_fd = _open_absolute_directory(parent_path or '/')
    lifecycle_fd = None
    try:
        info = os.fstat(parent_fd)
        if (not stat.S_ISDIR(info.st_mode)
                or info.st_mode & 0o022
                or not info.st_mode & 0o111):
            _fail('TRANSFER_SOCKET_DIRECTORY_INVALID')
        lifecycle_name = _component(f'.{name}.lifecycle.lock')
        lifecycle_fd = os.open(
            lifecycle_name,
            os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC,
            0o600, dir_fd=parent_fd,
        )
        lock_info = os.fstat(lifecycle_fd)
        if (not stat.S_ISREG(lock_info.st_mode) or lock_info.st_nlink != 1
                or lock_info.st_uid != os.geteuid()
                or stat.S_IMODE(lock_info.st_mode) != 0o600):
            _fail('TRANSFER_SOCKET_PATH_UNSAFE')
        try:
            fcntl.flock(lifecycle_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            _fail('TRANSFER_SOCKET_BUSY')

        try:
            old = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
        except FileNotFoundError:
            old = None
        if old is not None:
            if not stat.S_ISSOCK(old.st_mode) or old.st_uid != os.geteuid():
                _fail('TRANSFER_SOCKET_PATH_UNSAFE')
            old_identity = (old.st_dev, old.st_ino)
            probe = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET | socket.SOCK_CLOEXEC)
            try:
                probe.settimeout(1)
                probe.connect(config['socket_path'])
            except OSError:
                current = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
                if ((current.st_dev, current.st_ino) != old_identity
                        or not stat.S_ISSOCK(current.st_mode)
                        or current.st_uid != os.geteuid()):
                    _fail('TRANSFER_SOCKET_BUSY')
                os.unlink(name, dir_fd=parent_fd)
                os.fsync(parent_fd)
            else:
                _fail('TRANSFER_SOCKET_BUSY')
            finally:
                probe.close()
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET | socket.SOCK_CLOEXEC)
        bound_identity = None
        try:
            listener.bind(config['socket_path'])
            bound_info = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
            if not stat.S_ISSOCK(bound_info.st_mode) or bound_info.st_uid != os.geteuid():
                _fail('TRANSFER_SOCKET_PATH_UNSAFE')
            bound_identity = (bound_info.st_dev, bound_info.st_ino)
            os.chown(config['socket_path'], os.geteuid(), config['socket_gid'])
            os.chmod(config['socket_path'], 0o660)
            os.fsync(parent_fd)
            listener.listen(16)
            slots = threading.BoundedSemaphore(4)
            while True:
                connection, _address = listener.accept()
                if not slots.acquire(blocking=False):
                    _response(connection, ok=False, error_code='TRANSFER_BUSY')
                    connection.close()
                    continue

                def run(client):
                    try:
                        _handle_connection(client, config)
                    finally:
                        client.close()
                        slots.release()

                threading.Thread(target=run, args=(connection,), daemon=True).start()
        finally:
            listener.close()
            _unlink_bound_socket(parent_fd, name, bound_identity)
    finally:
        if lifecycle_fd is not None:
            os.close(lifecycle_fd)
        os.close(parent_fd)


def main(argv=None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if args in (['--help'], ['-h']):
        print('Usage: kiber-analyst-telegram-transfer-service --config ABSOLUTE_CONFIG')
        return 0
    try:
        if len(args) != 2 or args[0] != '--config':
            _fail('INVALID_REQUEST')
        serve(load_config(args[1]))
    except TransferError as exc:
        print(json.dumps({'ok': False, 'error_code': exc.code}, sort_keys=True))
        return 1
    except Exception:  # noqa: BLE001 - service startup failures are bounded.
        print('{"error_code":"TRANSFER_SERVICE_FAILED","ok":false}')
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
