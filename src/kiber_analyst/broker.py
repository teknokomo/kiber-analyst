"""Restricted Unix RPC gateway for allowlisted source-ingestion jobs."""
import array
import contextlib
import datetime
import fcntl
import grp
import hashlib
import io
import json
import os
import pwd
import re
import shutil
import socket
import socketserver
import sqlite3
import stat
import struct
import tempfile
import time
import uuid
from pathlib import Path, PurePosixPath
from typing import BinaryIO, Iterator

from kiber_analyst import __version__ as KIBER_ANALYST_VERSION
from kiber_analyst.config_paths import config_path, data_path, runtime_path
from kiber_analyst.connectors.source_ids import parse_source_id
from kiber_analyst.document_extract import (
    MARKDOWN_LANGUAGE_RE,
    MAX_DOCUMENT_BYTES,
    MAX_MARKDOWN_LANGUAGE_CHARS,
    MAX_MARKDOWN_SECTION_DEPTH,
    MAX_MARKDOWN_SECTION_TITLE_CHARS,
)
from kiber_analyst.embedding_contract import (
    LEGACY_ASR_EMBED_MODEL_KEY,
    MODEL_KEY,
)
from kiber_analyst.errors import LoadError
from kiber_analyst.jobapi import api_call, submit_command
from kiber_analyst.jobqueue import JobsError
from kiber_analyst.media_limits import (
    DEFAULT_TELEGRAM_MEDIA_BYTES,
    MAX_TELEGRAM_EXPORT_BYTES,
    MAX_TELEGRAM_MEDIA_BYTES,
    validate_telegram_media_limit,
)
from kiber_analyst.media_resume import resumed_photos
from kiber_analyst.project_catalog import (
    SLUG_RE,
    ProjectAccessPolicy,
    project_access_allowed,
    read_project_access_policy,
)
from kiber_analyst.project_catalog import request_key as project_request_key
from kiber_analyst.telegram_source import parse_telegram_source, telegram_scope_directory

ROOT = data_path()
CONFIG = config_path("sources.json")
PROJECT_ACCESS = config_path("project-access.json")
SOCKET = runtime_path("broker.sock")
CONTROLS = ('messages.jsonl', 'services.jsonl', 'manifest.json')
# Bound control files by the product storage ceiling, not the former 32 MiB
# in-memory IPC limit. JSONL is streamed below this bound.
CONTROL_FILE_MAX_BYTES = MAX_TELEGRAM_EXPORT_BYTES
ASR_PLAN_MAX_BYTES = 8 * 1024**2
SERVICES_MANIFEST_MAX_BYTES = 1024**2
TERMINAL = {'done', 'failed', 'timed_out', 'cancelled'}
ACTIVE = {'queued', 'running', 'waiting_retry', 'waiting_quota', 'submitting', 'cancel_pending'}
COMMANDS = {'ingest', 'embed', 'retry', 'job-status', 'job-list', 'job-logs',
            'queue-health', 'provider-health', 'source-status', 'media-status',
            'cancel', 'reindex', 'audit-log', 'renew-embed', 'search', 'asr',
            'asr-status', 'embed-asr', 'capabilities', 'project-list',
            'project-create', 'source-list', 'source-add', 'ingest-dry-run',
            'search-source', 'search-project', 'search-result', 'asr-pilot',
            'document-embed', 'document-import', 'document-import-dry-run',
            'document-upload-authorize'}
TRANSIENT = {'transient_database_error', 'server_error', 'network_error',
             'request_timeout', 'network_timeout'}
COUNTS = {'inserted', 'updated', 'skipped', 'absent', 'media_missing',
          'service_events', 'service_events_inserted', 'service_events_updated',
          'service_events_skipped', 'errors', 'segments_total', 'skipped_existing',
          'skipped_empty', 'completed', 'total', 'completed_batches', 'result_count',
          'files_total', 'files_done', 'files_failed', 'files_skipped', 'segments', 'empty',
          'threads', 'items', 'nonempty', 'incomplete', 'embeddings',
          'nonempty_items_without_embeddings', 'messages', 'unique_messages',
          'nonempty_messages', 'messages_with_media', 'nonempty_messages_without_embeddings'}
RETRYABLE_ERRORS = TRANSIENT | {'rate_limited'}
PUBLIC_ERROR_CATEGORIES = RETRYABLE_ERRORS | {
    'rate_limited', 'profile_auth', 'profile_configuration', 'policy_blocked',
    'request_rejected', 'provider_error', 'invalid_response', 'worker_restart',
}
MAX_ATTEMPTS = 3
RESERVE = 5 * 1024**3
SEARCH_MAX_LIMIT = 50
SEARCH_MAX_QUERY_CHARS = 150
SEARCH_WAIT_SECONDS = 55
# Bump when search behavior or its public result shape changes. Old requests
# remain in the audit database, but their fingerprints will no longer match.
SEARCH_CACHE_VERSION = f'{KIBER_ANALYST_VERSION}:search-2'
ASR_AUDIO_TYPES = {'audio', 'audio_file', 'voice', 'voice_message'}
ASR_VOICE_TYPES = {'voice', 'voice_message'}
ASR_AUDIO_EXTENSIONS = {'.flac', '.m4a', '.mp3', '.mp4', '.mpeg', '.mpga', '.ogg', '.wav', '.webm'}
ASR_MAX_FILE_BYTES = 25_000_000
ASR_MAX_MEDIA_BYTES = 100 * 1024**2
ASR_MANAGED_OPERATIONS = {
    'managed_asr_pilot', 'managed_asr_full', 'managed_asr_embed',
}
ASR_STATIC_OPERATIONS = {'asr_pilot', 'asr_full', 'asr_embed'}
ASR_REQUEST_OPERATIONS = ASR_MANAGED_OPERATIONS | ASR_STATIC_OPERATIONS
ASR_TRANSCRIPTION_OPERATIONS = {
    'asr_pilot', 'asr_full', 'managed_asr_pilot', 'managed_asr_full',
}
ASR_EMBEDDING_OPERATIONS = {'asr_embed', 'managed_asr_embed'}
ASR_STATUS_FIELDS = (
    'files_total', 'files_eligible', 'files_done', 'files_failed', 'files_skipped',
    'files_pending', 'segments', 'empty', 'embedding_segments_total',
    'embedding_segments_done', 'embedding_segments_pending', 'last_error_code',
)
TELEGRAM_SOURCE_RE = re.compile(
    r'telegram:(?P<chat>-[1-9][0-9]{0,18}):topic:(?P<topic>[1-9][0-9]{0,9})\Z'
)
DOCUMENT_SOURCE_RE = re.compile(r'document:(?P<id>[a-z0-9][a-z0-9._-]{0,62})\Z')
DOCUMENT_IMPORT_PUBLIC_CODES = {
    'DATABASE_UNAVAILABLE', 'DOCUMENT_IMPORT_BUSY', 'EXTRACTION_ARTIFACT_INVALID',
    'DOCUMENT_EXTRACTION_PARTIAL', 'DOCUMENT_STORAGE_QUOTA_EXCEEDED',
    'DOCUMENT_STORAGE_QUOTA_UNAVAILABLE', 'EXTRACTION_FAILED', 'EXTRACTION_RESOURCE_LIMIT',
    'EXTRACTION_TIMEOUT', 'SANDBOX_UNAVAILABLE',
    'FILE_TOO_LARGE', 'INVALID_PRINCIPAL', 'INVALID_PROJECT', 'INVALID_SOURCE_ID',
    'INVALID_TITLE', 'PROJECT_NOT_ALLOWED', 'SOURCE_CHANGED', 'SOURCE_CONFLICT',
    'SOURCE_REVISION_CONFLICT', 'STORAGE_CLEANUP_FAILED', 'STORAGE_CONFLICT',
    'STORAGE_KEY_INVALID', 'STORAGE_OBJECT_INVALID', 'STORAGE_OBJECT_MISMATCH',
    'STORAGE_OBJECT_MISSING', 'STORAGE_UNAVAILABLE', 'STORAGE_WRITE_FAILED',
    'UNSAFE_STORAGE_DIRECTORY', 'UNSAFE_UPLOAD_PATH', 'UPLOAD_NOT_FOUND',
    'DOCUMENT_UPLOAD_HASH_MISMATCH', 'DOCUMENT_UPLOAD_FILE_UNSAFE',
    'DOCUMENT_UPLOAD_FILE_MISSING', 'DOCUMENT_UPLOAD_MANIFEST_INVALID',
    'DOCUMENT_UPLOAD_TOO_LARGE', 'DOCUMENT_STORAGE_UNSAFE',
}
DOCUMENT_IMPORT_RETRYABLE_CODES = {'STORAGE_UNAVAILABLE', 'STORAGE_WRITE_FAILED'}
DOCUMENT_STORAGE_ERROR_STAGES = {
    'target_directory', 'temporary_directory',
    'source_open', 'source_stat', 'temporary_open', 'source_read',
    'temporary_write', 'temporary_fsync', 'source_verify', 'target_close',
    'source_close', 'publish_link', 'temporary_unlink', 'directory_open',
    'directory_fsync', 'cleanup_unlink',
}


class Refused(Exception):
    pass


_UCRED = struct.Struct('@iII')
_MAX_BROKER_REQUEST_BYTES = 1024
_MAX_SCM_RIGHTS = 253
_ANCILLARY_BYTES = (
    socket.CMSG_SPACE(_UCRED.size)
    + socket.CMSG_SPACE(_MAX_SCM_RIGHTS * array.array('i').itemsize)
)
_UINT32_MAX = (1 << 32) - 1


def _parse_linux_id(value, *, name):
    if isinstance(value, bool):
        raise JobsError(f'{name} is invalid')
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        raise JobsError(f'{name} is invalid') from None
    if parsed <= 0 or parsed > _UINT32_MAX or str(parsed) != str(value):
        raise JobsError(f'{name} is invalid')
    return parsed


def _broker_client_uids(primary_value, additional_value, *, default_uid):
    """Return the exact UIDs whose processes receive ordinary broker access."""
    primary = _parse_linux_id(
        default_uid if primary_value is None else primary_value,
        name='Broker client peer UID',
    )
    result = [primary]
    if additional_value:
        if not isinstance(additional_value, str):
            raise JobsError('Additional broker client UIDs are invalid')
        for value in additional_value.split(','):
            if not value or value.strip() != value:
                raise JobsError('Additional broker client UIDs are invalid')
            result.append(_parse_linux_id(value, name='Broker client peer UID'))
    if len(result) != len(set(result)):
        raise JobsError('Broker client peer UIDs contain duplicates')
    return frozenset(result)


def _restricted_peer_identity(
    uid_value, gid_value, *, client_uids, role_name, require_gid=False,
):
    """Validate one non-client service identity from per-message credentials."""
    if uid_value is None:
        if gid_value is not None:
            raise JobsError(f'{role_name} GID requires a UID')
        return None, None
    peer_uid = _parse_linux_id(uid_value, name=f'{role_name} peer UID')
    if peer_uid in client_uids:
        raise JobsError(f'{role_name} UID must be separate from broker client UIDs')
    if gid_value is None:
        if require_gid:
            raise JobsError(f'{role_name} GID is required')
        return peer_uid, None
    peer_gid = _parse_linux_id(gid_value, name=f'{role_name} peer GID')
    try:
        grp.getgrgid(peer_gid)
        account = pwd.getpwuid(peer_uid)
        account_groups = set(os.getgrouplist(account.pw_name, account.pw_gid))
    except (KeyError, OSError):
        raise JobsError(f'{role_name} peer identity is unavailable in NSS') from None
    if peer_gid in account_groups:
        raise JobsError(f'{role_name} GID must not be an account group')
    return peer_uid, peer_gid


def _transfer_peer_identity(uid_value, gid_value, *, client_uids):
    """Validate the document-transfer identity, distinct from broker clients."""
    return _restricted_peer_identity(
        uid_value, gid_value, client_uids=client_uids, role_name='Document transfer',
    )


def _telegram_transfer_peer_identity(uid_value, gid_value, *, client_uids):
    """Validate Telegram transfer's exact UID/primary-GID identity pair."""
    return _restricted_peer_identity(
        uid_value, gid_value, client_uids=client_uids,
        role_name='Telegram transfer', require_gid=True,
    )


def _validate_restricted_peer_identities(document_identity, telegram_identity):
    """Reject overlapping identities before binding the broker socket."""
    document_uid, document_gid = document_identity
    telegram_uid, telegram_gid = telegram_identity
    if (document_uid is not None and telegram_uid == document_uid
            and (document_gid is None or telegram_gid == document_gid)):
        raise JobsError('Restricted broker peer identities overlap')


def _broker_peer_role(
    uid, gid, *, client_uids, transfer_uid, transfer_gid,
    telegram_transfer_uid=None, telegram_transfer_gid=None,
):
    """Classify the process that sent this request, not the connect-time peer."""
    if (transfer_uid is not None and uid == transfer_uid
            and (transfer_gid is None or gid == transfer_gid)):
        return 'document-transfer'
    if (telegram_transfer_uid is not None and uid == telegram_transfer_uid
            and gid == telegram_transfer_gid):
        return 'telegram-transfer'
    if uid in client_uids:
        return 'client'
    raise Refused('PEER_NOT_ALLOWED')


def _validate_peer_command(owner, command, endpoint='combined'):
    role_commands = {
        'document-transfer': {'document-upload-authorize'},
        'telegram-transfer': {'project-list', 'source-add'},
    }
    if owner not in {'client', *role_commands}:
        raise Refused('PEER_NOT_ALLOWED')
    if owner in role_commands and command not in role_commands[owner]:
        raise Refused('COMMAND_NOT_ALLOWED')
    if command == 'document-upload-authorize' and owner != 'document-transfer':
        raise Refused('COMMAND_NOT_ALLOWED')
    if endpoint == 'client' and owner != 'client':
        raise Refused('TRANSFER_ENDPOINT_REQUIRED')
    if endpoint == 'document-transfer' and owner != 'document-transfer':
        raise Refused('PEER_NOT_ALLOWED')
    if endpoint == 'telegram-transfer' and owner != 'telegram-transfer':
        raise Refused('PEER_NOT_ALLOWED')


def _receive_broker_request(sock):
    """Read one bounded line and the kernel credentials of its sender.

    SO_PEERCRED is fixed at connect time and is unsafe after SCM_RIGHTS socket
    handoff. SO_PASSCRED binds authorization to the process sending each byte.
    Any received descriptors are closed and rejected.
    """
    if not all(hasattr(socket, name) for name in ('SO_PASSCRED', 'SCM_CREDENTIALS')):
        raise Refused('PEER_CREDENTIALS_UNAVAILABLE')
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
    except OSError:
        raise Refused('PEER_CREDENTIALS_UNAVAILABLE') from None

    message_flags = getattr(socket, 'MSG_CMSG_CLOEXEC', 0)
    if not message_flags:
        raise Refused('PEER_CREDENTIALS_UNAVAILABLE')
    payload = bytearray()
    identity = None
    while len(payload) <= _MAX_BROKER_REQUEST_BYTES:
        try:
            chunk, ancillary, flags, _address = sock.recvmsg(
                _MAX_BROKER_REQUEST_BYTES + 1 - len(payload),
                _ANCILLARY_BYTES,
                message_flags,
            )
        except OSError:
            raise Refused('PEER_CREDENTIALS_UNAVAILABLE') from None

        credentials = []
        received_fds = []
        ancillary_invalid = bool(flags & (socket.MSG_CTRUNC | socket.MSG_TRUNC))
        try:
            for level, kind, data in ancillary:
                if level != socket.SOL_SOCKET:
                    ancillary_invalid = True
                elif kind == socket.SCM_CREDENTIALS:
                    if len(data) != _UCRED.size:
                        ancillary_invalid = True
                    else:
                        credentials.append(_UCRED.unpack(data))
                elif kind == socket.SCM_RIGHTS:
                    fds = array.array('i')
                    usable = len(data) - (len(data) % fds.itemsize)
                    if usable:
                        fds.frombytes(data[:usable])
                        received_fds.extend(fds)
                    ancillary_invalid = True
                else:
                    ancillary_invalid = True
        finally:
            for received_fd in received_fds:
                with contextlib.suppress(OSError):
                    os.close(received_fd)

        if ancillary_invalid:
            raise Refused('INVALID_REQUEST')
        if not credentials or any(value != credentials[0] for value in credentials[1:]):
            raise Refused('PEER_CREDENTIALS_UNAVAILABLE')
        current = credentials[0]
        if current[0] <= 0:
            raise Refused('PEER_CREDENTIALS_UNAVAILABLE')
        if identity is None:
            identity = current
        elif identity != current:
            raise Refused('INVALID_REQUEST')
        if not chunk:
            raise Refused('INVALID_REQUEST')
        payload.extend(chunk)
        if len(payload) > _MAX_BROKER_REQUEST_BYTES:
            raise Refused('INVALID_REQUEST')
        newline = payload.find(b'\n')
        if newline >= 0:
            if newline != len(payload) - 1:
                raise Refused('INVALID_REQUEST')
            return bytes(payload), identity
    raise Refused('INVALID_REQUEST')


class _BrokerUnixStreamServer(socketserver.UnixStreamServer):
    def server_bind(self):
        if (not hasattr(socket, 'SO_PASSCRED') or not hasattr(socket, 'SCM_CREDENTIALS')
                or not getattr(socket, 'MSG_CMSG_CLOEXEC', 0)):
            raise JobsError('Kernel per-message credentials are unavailable')
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
        super().server_bind()


def _validated_asr_plan(plan, source_id, input_fingerprint):
    parsed_source = telegram_export_source(source_id)
    if (parsed_source is None or not parsed_source[0].startswith('-')
            or not isinstance(plan, dict) or plan.get('version') != 2
            or plan.get('source_id') != source_id
            or plan.get('input_fingerprint') != input_fingerprint
            or plan.get('run_id') != 'ka-' + input_fingerprint[:28]
            or not re.fullmatch(r'[0-9a-f]{64}', str(plan.get('normalized_sha256', '')))):
        raise Refused('ASR_WORKSPACE_CONFLICT')
    files = plan.get('files')
    skipped = plan.get('skipped_by_reason')
    skipped_valid = isinstance(skipped, dict) and all(
        key in {'missing_media', 'over_100_MiB', 'provider_file_limit', 'unsupported_format'}
        and type(value) is int and value >= 0
        for key, value in skipped.items()
    )
    if (not isinstance(files, list) or not isinstance(skipped, dict)
            or type(plan.get('files_total')) is not int
            or type(plan.get('files_eligible')) is not int
            or type(plan.get('files_skipped')) is not int
            or plan['files_total'] < len(files)
            or plan['files_eligible'] != len(files)
            or plan['files_eligible'] + plan['files_skipped'] != plan['files_total']
            or not skipped_valid
            or plan['files_skipped'] != sum(skipped.values())):
        raise Refused('ASR_WORKSPACE_CONFLICT')
    chat, _topic = parsed_source
    refs = set()
    for item in files:
        if not isinstance(item, dict):
            raise Refused('ASR_WORKSPACE_CONFLICT')
        ref = item.get('external_ref')
        message_id = item.get('message_id')
        media_type = item.get('media_type')
        media_path = item.get('media_path')
        size = item.get('size_bytes')
        digest = item.get('sha256')
        try:
            media_parts = parts(media_path)
        except Refused:
            raise Refused('ASR_WORKSPACE_CONFLICT') from None
        if (not isinstance(ref, str) or not re.fullmatch(rf'tg:{re.escape(chat)}:[1-9][0-9]{{0,18}}', ref)
                or ref in refs or not isinstance(message_id, str)
                or not re.fullmatch(r'[1-9][0-9]{0,18}', message_id)
                or ref != f'tg:{chat}:{message_id}'
                or media_type not in ASR_AUDIO_TYPES
                or len(media_parts) != 3 or media_parts[0] not in {'media', 'media-resume'}
                or media_parts[1] != message_id
                or type(size) is not int or not 0 < size <= ASR_MAX_FILE_BYTES
                or not isinstance(digest, str) or not re.fullmatch(r'[0-9a-f]{64}', digest)):
            raise Refused('ASR_WORKSPACE_CONFLICT')
        refs.add(ref)
    return plan


def identifier(value):
    try:
        if str(uuid.UUID(value)) == value:
            return value
    except (ValueError, TypeError, AttributeError):
        pass
    raise Refused('INVALID_REQUEST_ID')


def timestamp():
    return datetime.datetime.now(datetime.UTC).isoformat()


def search_fingerprint(source_id, project, query, limit, document_filters=None):
    payload = {
        'cache_version': SEARCH_CACHE_VERSION,
        'source_id': source_id,
        'project': project,
        'query': query,
        'limit': limit,
    }
    if document_filters:
        payload['document_filters'] = {
            key: value for key, value in document_filters.items() if value is not None
        }
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(',', ':'))
    return hashlib.sha256(encoded.encode()).hexdigest()


DOCUMENT_SEARCH_FLAGS = {
    '--document-id': 'document_id',
    '--document-version': 'document_version',
    '--document-status': 'document_status',
    '--document-extraction-version': 'document_extraction_version',
}


def _parse_search_tail(values):
    """Parse the optional bounded limit and document filters from broker argv."""
    rest = list(values)
    if any(not isinstance(value, str) for value in rest):
        raise Refused('INVALID_SEARCH_FILTER')
    limit_text = None
    if rest and not rest[0].startswith('--'):
        limit_text = rest.pop(0)
    filters = {}
    while rest:
        flag = rest.pop(0)
        name = DOCUMENT_SEARCH_FLAGS.get(flag)
        if name is None or name in filters or not rest:
            raise Refused('INVALID_SEARCH_FILTER')
        value = rest.pop(0)
        if not value or value.startswith('--'):
            raise Refused('INVALID_SEARCH_FILTER')
        filters[name] = value
    for name in ('document_version', 'document_extraction_version'):
        if name in filters:
            value = filters[name]
            if re.fullmatch(r'[1-9][0-9]{0,8}', value) is None:
                raise Refused('INVALID_DOCUMENT_VERSION' if name == 'document_version'
                              else 'INVALID_DOCUMENT_EXTRACTION_VERSION')
            filters[name] = int(value)
    _validate_document_search_filters(filters)
    return limit_text, filters


def _validate_document_search_filters(filters):
    if not isinstance(filters, dict) or set(filters) - set(DOCUMENT_SEARCH_FLAGS.values()):
        raise Refused('INVALID_SEARCH_FILTER')
    if 'document_id' in filters:
        value = filters['document_id']
        try:
            normalized = str(uuid.UUID(value)) if isinstance(value, str) else None
        except (ValueError, TypeError, AttributeError):
            normalized = None
        if normalized is None or normalized != value:
            raise Refused('INVALID_DOCUMENT_ID')
    for name in ('document_version', 'document_extraction_version'):
        if name in filters and (type(filters[name]) is not int or filters[name] < 1):
            raise Refused('INVALID_DOCUMENT_VERSION' if name == 'document_version'
                          else 'INVALID_DOCUMENT_EXTRACTION_VERSION')
    if ('document_status' in filters
            and (not isinstance(filters['document_status'], str)
                 or filters['document_status'] not in {'undetermined', 'proposal', 'approved'})):
        raise Refused('INVALID_DOCUMENT_STATUS')


def _document_search_argv(filters):
    result = []
    for flag, name in DOCUMENT_SEARCH_FLAGS.items():
        value = filters.get(name)
        if value is not None:
            result.extend((flag, str(value)))
    return result


def _safe_document_locator(value):
    integer_fields = {
        'start', 'end', 'line_start', 'line_end', 'page', 'table', 'row',
        'column', 'paragraph', 'block', 'byte_start', 'byte_end',
    }
    allowed = {
        'kind', 'start', 'end', 'line_start', 'line_end', 'page', 'extraction',
        'table', 'row', 'column', 'paragraph', 'block', 'byte_start', 'byte_end',
        'section_path', 'fence', 'language',
    }
    if not isinstance(value, dict) or not value or set(value) - allowed:
        raise Refused('SEARCH_RESULT_INVALID')
    safe = {}
    for key, item in value.items():
        if key in {'kind', 'extraction'}:
            if (not isinstance(item, str) or not item
                    or len(item) > 32
                    or re.fullmatch(r'[a-z][a-z0-9_]*', item) is None):
                raise Refused('SEARCH_RESULT_INVALID')
            safe[key] = item
        elif key in integer_fields:
            maximum = MAX_DOCUMENT_BYTES if key in {'byte_start', 'byte_end'} else 2_147_483_647
            if type(item) is not int or not 0 <= item <= maximum:
                raise Refused('SEARCH_RESULT_INVALID')
            safe[key] = item
        elif key == 'section_path':
            if (not isinstance(item, list) or len(item) > MAX_MARKDOWN_SECTION_DEPTH
                    or any(not isinstance(part, str)
                           or len(part) > MAX_MARKDOWN_SECTION_TITLE_CHARS
                           or '\x00' in part for part in item)):
                raise Refused('SEARCH_RESULT_INVALID')
            safe[key] = list(item)
        elif key == 'fence':
            if not isinstance(item, str) or item not in {'`', '~'}:
                raise Refused('SEARCH_RESULT_INVALID')
            safe[key] = item
        elif key == 'language':
            if (not isinstance(item, str) or len(item) > MAX_MARKDOWN_LANGUAGE_CHARS
                    or MARKDOWN_LANGUAGE_RE.fullmatch(item) is None):
                raise Refused('SEARCH_RESULT_INVALID')
            safe[key] = item
        else:
            raise Refused('SEARCH_RESULT_INVALID')

    if (('start' in safe and 'end' in safe and safe['end'] < safe['start'])
            or ('line_start' in safe and 'line_end' in safe
                and safe['line_end'] < safe['line_start'])
            or ('byte_start' in safe and 'byte_end' in safe
                and safe['byte_end'] < safe['byte_start'])):
        raise Refused('SEARCH_RESULT_INVALID')

    kind = safe.get('kind')
    if isinstance(kind, str) and kind.startswith('markdown_'):
        required = {
            'kind', 'block', 'byte_start', 'byte_end', 'start', 'end',
            'line_start', 'line_end', 'section_path',
        }
        markdown_kinds = {
            'markdown_heading', 'markdown_blank', 'markdown_code',
            'markdown_list', 'markdown_table', 'markdown_paragraph',
        }
        if (kind not in markdown_kinds or not required.issubset(safe)
                or ('row' in safe) != (kind == 'markdown_table')
                or ('fence' in safe) != (kind == 'markdown_code')
                or ('language' in safe and kind != 'markdown_code')):
            raise Refused('SEARCH_RESULT_INVALID')
    elif {'block', 'byte_start', 'byte_end', 'section_path', 'fence', 'language'} & safe.keys():
        raise Refused('SEARCH_RESULT_INVALID')
    return safe


def _safe_document_result_fields(item):
    fields = {}
    for name in ('document_id', 'document_version_id', 'document_extraction_id'):
        value = item.get(name)
        try:
            normalized = str(uuid.UUID(value)) if isinstance(value, str) else None
        except (ValueError, TypeError, AttributeError):
            normalized = None
        if normalized is None or normalized != value:
            raise Refused('SEARCH_RESULT_INVALID')
        fields[name] = value
    for name in ('document_version', 'document_extraction_version'):
        value = item.get(name)
        if type(value) is not int or value < 1:
            raise Refused('SEARCH_RESULT_INVALID')
        fields[name] = value
    status = item.get('document_status')
    if status not in {'undetermined', 'proposal', 'approved'}:
        raise Refused('SEARCH_RESULT_INVALID')
    fields['document_status'] = status
    fields['locator'] = _safe_document_locator(item.get('locator'))
    return fields


def asr_embed_fingerprint(source_id, source_fingerprint, asr_revision, project,
                          *, scope, legacy=False):
    payload = {
        'source_id': source_id,
        'source_fingerprint': source_fingerprint,
        'asr_revision': asr_revision,
        'project': project,
    }
    if not legacy:
        payload['embedding_model'] = MODEL_KEY
    if scope == 'managed':
        payload['scope'] = 'managed'
    return hashlib.sha256(json.dumps(
        payload, sort_keys=True, separators=(',', ':'),
    ).encode()).hexdigest()


def telegram_topic_source(source_id):
    """Parse a Telegram topic identifier without accepting paths or flags."""
    if not isinstance(source_id, str):
        return None
    match = TELEGRAM_SOURCE_RE.fullmatch(source_id)
    return (match.group('chat'), match.group('topic')) if match else None


def telegram_export_source(source_id):
    """Parse either a complete group export or one forum topic export."""
    return parse_telegram_source(source_id)


def private(info, directory=False, *, owner=None):
    mode = 0o700 if directory else 0o600
    valid_type = stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode)
    if (not valid_type or info.st_uid != (os.getuid() if owner is None else owner)
            or stat.S_IMODE(info.st_mode) != mode
            or (not directory and info.st_nlink != 1)):
        raise Refused('UNSAFE_INPUT')


def parts(value):
    if not isinstance(value, str):
        raise Refused('UNSAFE_PATH')
    result = value.split('/')
    if any(not p or p in ('.', '..') or '\x00' in p or '\\' in p for p in result):
        raise Refused('UNSAFE_PATH')
    return result


@contextlib.contextmanager
def descend(fd, components, create=False, *, owner=None):
    with contextlib.ExitStack() as stack:
        for name in components:
            if create:
                try:
                    os.mkdir(name, 0o700, dir_fd=fd)
                except FileExistsError:
                    pass
            fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            stack.callback(os.close, fd)
            private(os.fstat(fd), directory=True, owner=owner)
        yield fd


@contextlib.contextmanager
def open_input(fd, name, *, owner=None):
    handle = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
    with os.fdopen(handle, 'rb') as stream:
        private(os.fstat(stream.fileno()), owner=owner)
        yield stream


def read_input(fd, name, maximum=32 * 1024**2, *, owner=None):
    with open_input(fd, name, owner=owner) as stream:
        before = os.fstat(stream.fileno())
        if before.st_size > maximum:
            raise Refused('INPUT_TOO_LARGE')
        chunks = []
        total = 0
        while chunk := stream.read(min(1024 * 1024, maximum - total + 1)):
            total += len(chunk)
            if total > maximum:
                raise Refused('INPUT_TOO_LARGE')
            chunks.append(chunk)
        after = os.fstat(stream.fileno())
        if (_media_stat_token(before) != _media_stat_token(after)
                or total != before.st_size):
            raise Refused('DATA_MISMATCH')
        return b''.join(chunks)


def _copy_input(fd, name, destination_fd, expected_sha256, maximum, *, owner=None):
    """Copy a control file with bounded memory and hash the exact staged bytes."""
    with open_input(fd, name, owner=owner) as source:
        before = os.fstat(source.fileno())
        if before.st_size > maximum:
            raise Refused('INPUT_TOO_LARGE')
        output = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                         0o600, dir_fd=destination_fd)
        digest = hashlib.sha256()
        total = 0
        try:
            with os.fdopen(output, 'wb') as target:
                while chunk := source.read(1024 * 1024):
                    total += len(chunk)
                    if total > maximum:
                        raise Refused('INPUT_TOO_LARGE')
                    digest.update(chunk)
                    target.write(chunk)
                after = os.fstat(source.fileno())
                if (_media_stat_token(before) != _media_stat_token(after)
                        or total != before.st_size or digest.hexdigest() != expected_sha256):
                    raise Refused('HASH_MISMATCH')
                target.flush()
                os.fsync(target.fileno())
        except BaseException:
            try:
                os.unlink(name, dir_fd=destination_fd)
            except FileNotFoundError:
                pass
            raise
        return total


def _hash_input(fd, name, maximum, *, owner=None):
    try:
        with open_input(fd, name, owner=owner) as stream:
            before = os.fstat(stream.fileno())
            if before.st_size > maximum:
                raise Refused('INPUT_TOO_LARGE')
            digest = hashlib.sha256()
            total = 0
            while chunk := stream.read(1024 * 1024):
                total += len(chunk)
                if total > maximum:
                    raise Refused('INPUT_TOO_LARGE')
                digest.update(chunk)
            after = os.fstat(stream.fileno())
            if _media_stat_token(before) != _media_stat_token(after) or total != before.st_size:
                raise Refused('DATA_MISMATCH')
            return total, digest.hexdigest()
    except OSError:
        raise Refused('DATA_MISMATCH') from None


def _iter_jsonl_input(fd, name, maximum=CONTROL_FILE_MAX_BYTES, *, owner=None):
    """Yield one validated JSON object at a time from a stable private file."""
    with open_input(fd, name, owner=owner) as stream:
        before = os.fstat(stream.fileno())
        if before.st_size > maximum:
            raise Refused('INPUT_TOO_LARGE')
        total = 0
        while raw := stream.readline(4 * 1024**2 + 1):
            total += len(raw)
            if total > maximum or len(raw) > 4 * 1024**2:
                raise Refused('INPUT_TOO_LARGE')
            try:
                row = json.loads(raw)
            except (ValueError, UnicodeError):
                raise Refused('DATA_MISMATCH') from None
            if not isinstance(row, dict):
                raise Refused('DATA_MISMATCH')
            yield row
        after = os.fstat(stream.fileno())
        if _media_stat_token(before) != _media_stat_token(after) or total != before.st_size:
            raise Refused('DATA_MISMATCH')


def registry(path):
    info = path.lstat()
    if (info.st_uid != 0 or not stat.S_ISREG(info.st_mode) or info.st_mode & 0o022
            or info.st_nlink != 1):
        raise Refused('UNSAFE_REGISTRY')
    values = json.loads(path.read_text())
    for source, entry in values.items():
        if parse_source_id(source) is not None:
            # External sources carry no staged files, so they register with a
            # project only; no control hashes exist for them.
            if set(entry) != {'project'} or not re.fullmatch(
                    r'[a-z0-9][a-z0-9-]{0,62}', entry['project']):
                raise Refused('INVALID_REGISTRY')
            continue
        if telegram_export_source(source) is None:
            raise Refused('INVALID_REGISTRY')
        if (set(entry) not in ({'project', 'hashes'}, {'project', 'hashes', 'asr_enabled'})
                or not re.fullmatch(r'[a-z0-9][a-z0-9-]{0,62}', entry['project'])
                or ('asr_enabled' in entry and type(entry['asr_enabled']) is not bool)):
            raise Refused('INVALID_REGISTRY')
        if set(entry['hashes']) != set(CONTROLS) or not all(
            re.fullmatch(r'[a-f0-9]{64}', value) for value in entry['hashes'].values()
        ):
            raise Refused('INVALID_REGISTRY')
    return values


def write_file(fd, name, data):
    out = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=fd)
    with os.fdopen(out, 'wb') as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())


def _media_stat_token(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_nlink, info.st_size,
            info.st_mtime_ns, info.st_ctime_ns)


def verify_media_files(root, items, *, owner=None):
    """Stream-check staged media each time an immutable revision is reused."""
    for rel, size, digest in items:
        with descend(root, rel[:-1], owner=owner) as parent:
            with open_input(parent, rel[-1], owner=owner) as stream:
                before = os.fstat(stream.fileno())
                if before.st_size != size:
                    raise Refused('DATA_MISMATCH')
                actual = hashlib.file_digest(stream, 'sha256').hexdigest()
                after = os.fstat(stream.fileno())
                if (_media_stat_token(before) != _media_stat_token(after)
                        or actual != digest):
                    raise Refused('DATA_MISMATCH')


def copy_media(source, output, items, *, owner=None):
    for rel, size, digest in items:
        with descend(source, rel[:-1], owner=owner) as old, descend(output, rel[:-1], create=True) as new:
            with open_input(old, rel[-1], owner=owner) as src:
                before = os.fstat(src.fileno())
                if before.st_size != size:
                    raise Refused('DATA_MISMATCH')
                dest = os.open(rel[-1], os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                               0o600, dir_fd=new)
                actual = hashlib.sha256()
                left = size
                with os.fdopen(dest, 'wb') as dst:
                    while left:
                        data = src.read(min(1024**2, left))
                        if not data:
                            raise Refused('DATA_MISMATCH')
                        dst.write(data)
                        actual.update(data)
                        left -= len(data)
                    after = os.fstat(src.fileno())
                    if (src.read(1) or actual.hexdigest() != digest
                            or _media_stat_token(before) != _media_stat_token(after)):
                        raise Refused('DATA_MISMATCH')
                    dst.flush()
                    if os.fstat(dst.fileno()).st_size != size:
                        raise Refused('DATA_MISMATCH')
                    os.fsync(dst.fileno())
            os.fsync(new)


def _manifest_media_limit(data):
    try:
        manifest = json.loads(data)
        return validate_telegram_media_limit(
            manifest.get("max_file_bytes", DEFAULT_TELEGRAM_MEDIA_BYTES)
        )
    except (ValueError, AttributeError):
        raise Refused("UNSAFE_MEDIA") from None


def media_items(data: bytes | BinaryIO, manifest_limit=DEFAULT_TELEGRAM_MEDIA_BYTES) -> Iterator[tuple[list[str], int, str]]:
    try:
        validate_telegram_media_limit(manifest_limit)
    except ValueError:
        raise Refused("UNSAFE_MEDIA") from None
    stream = io.BytesIO(data) if isinstance(data, bytes) else data
    def bounded_lines():
        while True:
            line = stream.readline(4 * 1024**2 + 1)
            if not line:
                return
            yield line

    lines = bounded_lines()
    for line in lines:
        if len(line) > 4 * 1024**2:
            raise Refused('UNSAFE_MEDIA')
        try:
            row = json.loads(line)
        except (ValueError, UnicodeError):
            raise Refused('UNSAFE_MEDIA') from None
        if not isinstance(row, dict) or type(row.get('message_id')) is not int or row['message_id'] <= 0:
            raise Refused('UNSAFE_MEDIA')
        media = row.get('media')
        if media is None:
            continue
        if not isinstance(media, dict):
            raise Refused('UNSAFE_MEDIA')
        value = media.get('path')
        if value is None:
            continue
        rel = parts(value)
        size = media.get('size', media.get('size_bytes'))
        digest = media.get('sha256')
        limit = media.get('max_file_bytes', manifest_limit)
        if (len(rel) != 3 or rel[:2] != ['media', str(row['message_id'])]
                or type(size) is not int or not 0 < size <= MAX_TELEGRAM_MEDIA_BYTES
                or type(limit) is not int or not 0 < limit <= MAX_TELEGRAM_MEDIA_BYTES
                or limit > manifest_limit or size > limit
                or not isinstance(digest, str) or not re.fullmatch(r'[a-f0-9]{64}', digest)):
            raise Refused('UNSAFE_MEDIA')
        yield rel, size, digest


def publish_resume(source, output, checkpoint, records, *, owner=None, publish_owner=None,
                   media_source=None):
    """Publish recovered files at the roots declared by their checkpoint receipts."""
    files_by_root = {'media': [], 'media-resume': []}
    for receipt in records.values():
        relative = parts(receipt['path'])
        if len(relative) != 3 or relative[0] not in files_by_root:
            raise Refused('RESUME_PATH_UNSAFE')
        item = (relative, receipt['size'], receipt['sha256'])
        files_by_root[relative[0]].append(item)
    if files_by_root['media'] and media_source is None:
        raise Refused('RESUME_SOURCE_UNAVAILABLE')
    output_files = [item for group in files_by_root.values() for item in group]
    existing_owner = publish_owner[0] if publish_owner else None
    try:
        with descend(output, ['media-resume'], owner=existing_owner) as existing:
            if read_input(existing, 'status.json', owner=existing_owner) != checkpoint:
                raise Refused('RESUME_REVISION_CONFLICT')
            verify_media_files(output, output_files, owner=existing_owner)
            return
    except FileNotFoundError:
        if 'media-resume' in os.listdir(output):
            raise Refused('RESUME_REVISION_CONFLICT') from None
    free = os.fstatvfs(output)
    if free.f_bavail * free.f_frsize < RESERVE + sum(size for _, size, _ in output_files):
        raise Refused('INSUFFICIENT_SPACE')

    def publish_existing_or_copy(items, *, source_root, target_root):
        missing = []
        for item in items:
            try:
                verify_media_files(target_root, [item], owner=existing_owner)
            except FileNotFoundError:
                missing.append(item)
        if missing:
            copy_media(source_root, target_root, missing, owner=owner)
        verify_media_files(target_root, items, owner=existing_owner)

    # These paths are inside an unpublished .stage directory in broker use.
    # Write media-root receipts first; retries verify and reuse an already
    # copied file instead of replacing it. The checkpoint is published only
    # after every declared file has passed its size/hash check.
    publish_existing_or_copy(
        files_by_root['media'], source_root=media_source, target_root=output,
    )
    temp = '.resume-' + uuid.uuid4().hex
    try:
        with descend(output, [temp], create=True) as target:
            resume_files = [
                (item[0][1:], item[1], item[2])
                for item in files_by_root['media-resume']
            ]
            copy_media(source, target, resume_files, owner=owner)
            write_file(target, 'status.json', checkpoint)
            if publish_owner:
                for _, dirs, names, fd in os.fwalk('.', topdown=False, dir_fd=target):
                    for name in dirs + names:
                        os.chown(name, *publish_owner, dir_fd=fd, follow_symlinks=False)
                os.fchown(target, *publish_owner)
            os.fsync(target)
        os.rename(temp, 'media-resume', src_dir_fd=output, dst_dir_fd=output)
        os.fsync(output)
        verify_media_files(output, output_files, owner=existing_owner)
    finally:
        with contextlib.suppress(FileNotFoundError):
            shutil.rmtree(temp, dir_fd=output)


def media_revision(root, chat, topic):
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        with descend(fd, ['imports', chat, topic]) as source:
            try:
                with descend(source, ['media-resume']) as resume:
                    checkpoint = read_input(resume, 'status.json', 4 * 1024**2)
            except FileNotFoundError:
                if 'media-resume' in os.listdir(source):
                    raise Refused('RESUME_REVISION_CONFLICT') from None
                return ''
            return hashlib.sha256(checkpoint).hexdigest()
    finally:
        os.close(fd)


class Broker:
    def __init__(self, root, sources, worker_api=api_call, submit=submit_command,
                 authorized_projects=None, allow_project_create=False,
                 project_policy: ProjectAccessPolicy | None = None,
                 project_access_check=None):
        self.root = root
        self.sources = sources
        self.project_policy = project_policy
        self.project_access_check = project_access_check
        self.control_principal = project_policy.control_principal if project_policy else 'client'
        self.authorized_projects = set(
            project_policy.authorized_projects if project_policy else authorized_projects or ()
        )
        self.legacy_source_projects = {
            source_id: entry['project']
            for source_id, entry in sources.items()
            if isinstance(entry, dict) and isinstance(entry.get('project'), str)
        }
        self.allow_project_create = bool(
            project_policy.allow_project_create if project_policy else allow_project_create
        )
        self.worker_api = worker_api
        self.submit = submit
        self.db = sqlite3.connect(root / 'broker' / 'requests.sqlite3')
        self.db.row_factory = sqlite3.Row
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.execute('PRAGMA foreign_keys=ON')
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS requests (
                id TEXT PRIMARY KEY, owner TEXT NOT NULL, source TEXT NOT NULL,
                fingerprint TEXT NOT NULL, operation TEXT NOT NULL,
                argv TEXT NOT NULL, attempt INTEGER NOT NULL DEFAULT 1,
                created TEXT NOT NULL, updated TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'submitting', counts TEXT NOT NULL DEFAULT '{}',
                error_code TEXT, UNIQUE(owner,source,fingerprint,operation)
            );
            CREATE TABLE IF NOT EXISTS embed_renewals (
                previous_request_id TEXT PRIMARY KEY REFERENCES requests(id),
                request_id TEXT NOT NULL UNIQUE REFERENCES requests(id),
                previous_job_id TEXT NOT NULL,
                base_fingerprint TEXT NOT NULL,
                reason TEXT NOT NULL,
                completed_batches INTEGER NOT NULL,
                created TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS audit_log (
                seq INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, owner TEXT NOT NULL,
                command TEXT NOT NULL, source TEXT, request_id TEXT, job_id TEXT, result TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS broker_audit_owner_idx ON audit_log(owner,seq);
            CREATE TABLE IF NOT EXISTS attempts (
                request_id TEXT NOT NULL REFERENCES requests(id), attempt INTEGER NOT NULL,
                job_id TEXT NOT NULL UNIQUE, bound TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'queued', counts TEXT NOT NULL DEFAULT '{}',
                error_code TEXT, checked TEXT,
                PRIMARY KEY(request_id,attempt)
            );
            CREATE TABLE IF NOT EXISTS asr_request_meta (
                request_id TEXT PRIMARY KEY REFERENCES requests(id) ON DELETE CASCADE,
                input_fingerprint TEXT NOT NULL,
                run_id TEXT NOT NULL,
                phase TEXT NOT NULL,
                selected_refs_json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS asr_operation_slots (
                project TEXT NOT NULL, source TEXT NOT NULL,
                family TEXT NOT NULL CHECK (family IN ('transcription','embedding')),
                request_id TEXT NOT NULL UNIQUE REFERENCES requests(id) ON DELETE CASCADE,
                owner TEXT NOT NULL, operation TEXT NOT NULL,
                fingerprint TEXT NOT NULL, created TEXT NOT NULL,
                PRIMARY KEY(project,source,family)
            );
            CREATE TABLE IF NOT EXISTS project_grants (
                owner TEXT NOT NULL, project TEXT NOT NULL, title TEXT NOT NULL,
                request_key TEXT NOT NULL, created TEXT NOT NULL,
                PRIMARY KEY(owner,project)
            );
            CREATE TABLE IF NOT EXISTS managed_sources (
                owner TEXT NOT NULL, source TEXT NOT NULL, project TEXT NOT NULL,
                provider TEXT NOT NULL, metadata TEXT NOT NULL DEFAULT '{}', added TEXT NOT NULL,
                PRIMARY KEY(owner,source,project)
            );
            CREATE TABLE IF NOT EXISTS project_search_scope (
                request_id TEXT PRIMARY KEY REFERENCES requests(id) ON DELETE CASCADE,
                project TEXT NOT NULL, query_sha256 TEXT NOT NULL,
                result_limit INTEGER NOT NULL, request_fingerprint TEXT NOT NULL
            );
        """)
        managed_columns = {
            row['name'] for row in self.db.execute('PRAGMA table_info(managed_sources)')
        }
        if 'metadata' not in managed_columns:
            self.db.execute(
                "ALTER TABLE managed_sources ADD COLUMN metadata TEXT NOT NULL DEFAULT '{}'"
            )
        self._backfill_project_search_scope()

    def _backfill_project_search_scope(self):
        """Pin parameters of pre-scope project-search requests for future retries."""
        rows = self.db.execute(
            """SELECT r.* FROM requests r LEFT JOIN project_search_scope s ON s.request_id=r.id
               WHERE r.operation='project-search' AND s.request_id IS NULL"""
        ).fetchall()
        for row in rows:
            try:
                argv = json.loads(row['argv'])
            except (TypeError, json.JSONDecodeError):
                continue
            project = self._argv_project(argv)
            if (not isinstance(argv, list) or len(argv) != 7 or argv[0] != 'search'
                    or project is None or row['source'] != f'project:{project}'
                    or argv[2:5] != ['--project', project, '--limit']
                    or argv[6] != '--json'):
                continue
            query = argv[1]
            limit_text = argv[5]
            if (not isinstance(row['fingerprint'], str)
                    or re.fullmatch(r'[0-9a-f]{64}', row['fingerprint']) is None
                    or not isinstance(query, str) or not query or query != query.strip()
                    or len(query) > SEARCH_MAX_QUERY_CHARS
                    or any(ord(char) < 32 or ord(char) == 127 for char in query)
                    or query.lstrip().startswith('-')
                    or not isinstance(limit_text, str)
                    or re.fullmatch(r'(?:[1-9][0-9]?|50)', limit_text) is None):
                continue
            with self.db:
                self.db.execute(
                    """INSERT OR IGNORE INTO project_search_scope
                       (request_id,project,query_sha256,result_limit,request_fingerprint)
                       VALUES(?,?,?,?,?)""",
                    (row['id'], project, hashlib.sha256(query.encode()).hexdigest(),
                     int(limit_text), row['fingerprint']),
                )

    def source(self, source):
        if source not in self.sources:
            raise Refused('SOURCE_NOT_ALLOWED')
        entry = self.sources[source]
        fingerprint = hashlib.sha256(json.dumps(entry, sort_keys=True).encode()).hexdigest()
        if parse_source_id(source) is not None:
            # External sources have no staged import tree.
            return entry, fingerprint, None, None
        parsed_telegram = telegram_export_source(source)
        if parsed_telegram is None:
            raise Refused('UNSUPPORTED_SOURCE')
        chat, topic = parsed_telegram
        return entry, fingerprint, chat, telegram_scope_directory(topic)

    @staticmethod
    def _source_fingerprint_variants(source_id, entry):
        compact = hashlib.sha256(
            json.dumps(entry, sort_keys=True, ensure_ascii=False, separators=(',', ':')).encode()
        ).hexdigest()
        variants = {compact}
        if parse_source_id(source_id) is not None:
            # The legacy static-source path used json.dumps' default spaces.
            # Accept that exact historical identity for the same project.
            legacy = hashlib.sha256(
                json.dumps(entry, sort_keys=True).encode()
            ).hexdigest()
            variants.add(legacy)
        return variants

    def _project_granted(self, owner, project):
        if self.project_policy is not None:
            # `owner` remains the stable broker request namespace (`client`)
            # for compatibility with queued requests. Authorization uses the
            # principal fixed in the root-owned control policy.
            if not isinstance(project, str):
                return False
            try:
                check = self.project_access_check or project_access_allowed
                return bool(check(
                    self.control_principal, project,
                    policy=self.project_policy, minimum_role='manager',
                ))
            except JobsError:
                raise Refused('PROJECT_ACCESS_UNAVAILABLE') from None
            except Exception:
                raise Refused('PROJECT_ACCESS_UNAVAILABLE') from None
        if project in self.authorized_projects:
            return True
        return self.db.execute(
            'SELECT 1 FROM project_grants WHERE owner=? AND project=?', (owner, project),
        ).fetchone() is not None

    def _require_request_project(self, owner, row):
        project = self._argv_project(json.loads(row['argv']))
        try:
            operation = row['operation']
        except (IndexError, KeyError):
            operation = None
        if operation in ASR_MANAGED_OPERATIONS:
            if project is None or not self._project_granted(owner, project):
                raise Refused('PROJECT_NOT_ALLOWED')
            registered = self.db.execute(
                'SELECT 1 FROM managed_sources WHERE owner=? AND source=? AND project=?',
                (owner, row['source'], project),
            ).fetchone()
            if registered is None:
                raise Refused('SOURCE_NOT_REGISTERED')
        elif operation in {'document_embed', 'document_import'}:
            if project is None or not self._project_granted(owner, project):
                raise Refused('PROJECT_NOT_ALLOWED')
            registered = self.db.execute(
                "SELECT 1 FROM managed_sources WHERE owner=? AND source=? AND project=? "
                "AND provider='document'",
                (owner, row['source'], project),
            ).fetchone()
            if registered is None:
                raise Refused('SOURCE_NOT_REGISTERED')
        elif operation in ASR_STATIC_OPERATIONS:
            if project is None or not self._project_granted(owner, project):
                raise Refused('PROJECT_NOT_ALLOWED')
        legacy_source_scope = self.legacy_source_projects.get(row['source']) == project
        if project is not None and not self._project_granted(owner, project) and not legacy_source_scope:
            raise Refused('PROJECT_NOT_ALLOWED')
        return project

    def _require_static_asr_enabled(self, row):
        project = self._argv_project(json.loads(row['argv']))
        static_entry = self.sources.get(row['source'])
        if (not isinstance(static_entry, dict)
                or static_entry.get('asr_enabled') is not True
                or static_entry.get('project') != project):
            raise Refused('ASR_NOT_ENABLED')

    def _retry_source_candidates(self, owner, source_id, project):
        """Return current source identities without changing the request's saved scope."""
        candidates = []
        static = self.sources.get(source_id)
        static_matches = isinstance(static, dict) and static.get('project') == project
        registered = self.db.execute(
            'SELECT 1 FROM managed_sources WHERE owner=? AND source=? AND project=?',
            (owner, source_id, project),
        ).fetchone() is not None

        if registered or static_matches:
            try:
                candidates.append(self._managed_source_entry(owner, source_id, project))
            except Refused:
                # A legacy static request can still use its exact configured
                # source scope when no managed project grant exists.
                pass
        if static_matches:
            try:
                candidates.append(self.source(source_id))
            except Refused:
                pass
        unique = []
        seen = set()
        for candidate in candidates:
            if len(candidate) == 3:
                entry, fingerprint, parsed = candidate
                chat, topic = parsed if isinstance(parsed, tuple) and len(parsed) == 2 else (None, None)
            else:
                entry, fingerprint, chat, topic = candidate
            if chat is not None:
                topic = telegram_scope_directory(topic)
            if fingerprint not in seen:
                seen.add(fingerprint)
                unique.append((entry, fingerprint, chat, topic))
        return unique

    def _embed_source_for_request(self, owner, row, expected_fingerprint):
        project = self._require_request_project(owner, row)
        candidates = self._retry_source_candidates(owner, row['source'], project)
        for candidate in candidates:
            if (self._base_fingerprint(candidate[1])
                    == self._base_fingerprint(expected_fingerprint)):
                return candidate
        raise Refused('SOURCE_REVISION_CHANGED')

    def _asr_embed_source_for_request(self, owner, row, expected_fingerprint):
        """Revalidate scope, source identity, and model before dispatching ASR embeddings."""
        project = self._require_request_project(owner, row)
        operation = row['operation']
        if operation not in {'asr_embed', 'managed_asr_embed'}:
            raise Refused('RETRY_NOT_ALLOWED')
        argv = json.loads(row['argv'])
        expected_argv = [
            'asr', 'embed', '--all-runs', '--project', project,
            '--source-id', row['source'],
        ]
        if argv != expected_argv:
            raise Refused('SOURCE_REVISION_CHANGED')
        if operation == 'asr_embed':
            self._require_static_asr_enabled(row)

        candidates = self._retry_source_candidates(owner, row['source'], project)
        if not candidates:
            raise Refused('SOURCE_REVISION_CHANGED')
        overview = self.asr_overview(row['source'], project)
        scope = 'managed' if operation == 'managed_asr_embed' else 'static'
        for candidate in candidates:
            current_fingerprint = asr_embed_fingerprint(
                row['source'], candidate[1], overview.get('revision'),
                candidate[0]['project'], scope=scope,
            )
            fingerprints = {current_fingerprint}
            # Legacy requests omitted the model field while the worker used
            # this fixed model contract. They remain retryable only while it
            # is still the active model.
            if MODEL_KEY == LEGACY_ASR_EMBED_MODEL_KEY:
                fingerprints.add(asr_embed_fingerprint(
                    row['source'], candidate[1], overview.get('revision'),
                    candidate[0]['project'], scope=scope, legacy=True,
                ))
            if expected_fingerprint in fingerprints:
                return candidate
        raise Refused('SOURCE_REVISION_CHANGED')

    def _embed_row_matches_revision(self, row, revision_fingerprint):
        """Match renewal requests to the original ingest-bound embed revision."""
        if row['source_fingerprint'] == revision_fingerprint:
            return True
        request_id = row['id']
        seen = set()
        while request_id not in seen:
            seen.add(request_id)
            link = self.db.execute(
                'SELECT previous_request_id FROM embed_renewals WHERE request_id=?',
                (request_id,),
            ).fetchone()
            if link is None:
                return False
            previous = self.db.execute(
                'SELECT fingerprint FROM requests WHERE id=? AND owner=? AND source=? AND operation=?',
                (link['previous_request_id'], row['owner'], row['source'], 'embed'),
            ).fetchone()
            if previous is None:
                return False
            if previous['fingerprint'] == revision_fingerprint:
                return True
            request_id = link['previous_request_id']
        return False

    def project_list(self, owner):
        catalog = self.worker_api('project-catalog', mode='list')
        projects = catalog.get('projects') if isinstance(catalog, dict) else None
        if not isinstance(projects, list):
            raise Refused('PROJECT_CATALOG_UNAVAILABLE')
        if self.project_policy is not None:
            visible_slugs = self._accessible_projects()
        else:
            grants = {
                row['project'] for row in self.db.execute(
                    'SELECT project FROM project_grants WHERE owner=?', (owner,),
                )
            }
            visible_slugs = self.authorized_projects | grants
        visible = []
        for item in projects:
            if not isinstance(item, dict):
                continue
            slug, title = item.get('slug'), item.get('title')
            if (isinstance(slug, str) and SLUG_RE.fullmatch(slug)
                    and isinstance(title, str) and slug in visible_slugs):
                visible.append({'slug': slug, 'title': title})
        return {'projects': visible}

    def _accessible_projects(self):
        """Return projects visible to the configured control principal."""
        if self.project_policy is None:
            return set(self.authorized_projects)
        from kiber_analyst.project_access import accessible_project_slugs

        try:
            with self._project_connection() as conn, conn.transaction():
                conn.execute("SET TRANSACTION READ ONLY")
                conn.execute("SET LOCAL statement_timeout='10s'")
                return set(accessible_project_slugs(
                    conn,
                    principal=self.control_principal,
                    minimum_role='reader',
                    policy=self.project_policy,
                ))
        except Exception:
            raise Refused('PROJECT_ACCESS_UNAVAILABLE') from None

    @staticmethod
    def _project_connection():
        from kiber_analyst.project_catalog import _connect

        return _connect()

    def project_create(self, owner, slug, title):
        if (not self.allow_project_create
                or (self.project_policy is not None
                    and not self.project_policy.may_create_project(self.control_principal))):
            raise Refused('PROJECT_CREATE_DISABLED')
        if (not isinstance(slug, str) or SLUG_RE.fullmatch(slug) is None
                or not isinstance(title, str) or not title.strip() or len(title.strip()) > 120
                or any(ord(char) < 32 or ord(char) == 127 for char in title)):
            raise Refused('INVALID_PROJECT')
        title = title.strip()
        key = project_request_key(owner, slug, title)
        grant = self.db.execute(
            'SELECT title,request_key FROM project_grants WHERE owner=? AND project=?',
            (owner, slug),
        ).fetchone()
        if grant is not None:
            if grant['title'] != title or grant['request_key'] != key:
                raise Refused('PROJECT_ALREADY_EXISTS')
            return {'slug': slug, 'title': title, 'created': False}
        try:
            if self.project_policy is None:
                created = self.worker_api(
                    'project-catalog', mode='create', slug=slug, title=title,
                    owner=owner, request_key=key,
                )
            else:
                created = self.worker_api(
                    'project-catalog', mode='create', slug=slug, title=title,
                    owner=self.project_policy.installation_owner,
                    requester=self.control_principal,
                    delegated_principals=sorted(self.project_policy.delegated_principals),
                    request_key=key,
                )
        except JobsError as exc:
            if 'PROJECT_ALREADY_EXISTS' in str(exc):
                raise Refused('PROJECT_ALREADY_EXISTS') from None
            raise Refused('PROJECT_CREATE_FAILED') from None
        if (created.get('slug') != slug or created.get('title') != title
                or created.get('request_key') != key
                or type(created.get('created')) is not bool):
            raise Refused('PROJECT_CREATE_FAILED')
        with self.db:
            self.db.execute(
                'INSERT INTO project_grants(owner,project,title,request_key,created) VALUES(?,?,?,?,?)',
                (owner, slug, title, key, timestamp()),
            )
        return {'slug': slug, 'title': title, 'created': bool(created.get('created'))}

    @staticmethod
    def _valid_external_source(source_id):
        return parse_source_id(source_id) is not None

    def _managed_source_entry(self, owner, source_id, project):
        parsed_external = parse_source_id(source_id)
        telegram_parts = telegram_export_source(source_id)
        document_match = DOCUMENT_SOURCE_RE.fullmatch(source_id) if isinstance(source_id, str) else None
        if parsed_external is None and telegram_parts is None and document_match is None:
            raise Refused('UNSUPPORTED_SOURCE')
        if not isinstance(project, str) or SLUG_RE.fullmatch(project) is None:
            raise Refused('INVALID_PROJECT')
        if not self._project_granted(owner, project):
            raise Refused('PROJECT_NOT_ALLOWED')
        registered = self.db.execute(
            'SELECT provider,metadata FROM managed_sources WHERE owner=? AND source=? AND project=?',
            (owner, source_id, project),
        ).fetchone()
        static = self.sources.get(source_id)
        static_matches = isinstance(static, dict) and static.get('project') == project
        if registered is None and not static_matches:
            raise Refused('SOURCE_NOT_REGISTERED')
        if document_match is not None:
            if registered is None or registered['provider'] != 'document':
                raise Refused('SOURCE_NOT_REGISTERED')
            try:
                details = self.worker_api(
                    'document-source-overview', source_id=source_id, project=project,
                )
            except JobsError:
                raise Refused('DOCUMENT_SOURCE_UNAVAILABLE') from None
            versions = details.get('versions') if isinstance(details, dict) else None
            if not isinstance(versions, list):
                raise Refused('DOCUMENT_SOURCE_UNAVAILABLE')
            entry = {'project': project, 'document_id': details.get('document_id'),
                     'versions': versions}
            fingerprint = hashlib.sha256(json.dumps(
                entry, sort_keys=True, separators=(',', ':'),
            ).encode()).hexdigest()
            return entry, fingerprint, 'document'
        entry = {'project': project}
        if telegram_parts is not None:
            if registered is not None:
                try:
                    metadata = json.loads(registered['metadata'])
                except (TypeError, json.JSONDecodeError):
                    raise Refused('SOURCE_REGISTRATION_INVALID') from None
                hashes = metadata.get('hashes') if isinstance(metadata, dict) else None
                if (not isinstance(hashes, dict) or set(hashes) != set(CONTROLS)
                        or any(not isinstance(value, str)
                               or re.fullmatch(r'[0-9a-f]{64}', value) is None
                               for value in hashes.values())):
                    raise Refused('SOURCE_REGISTRATION_INVALID')
                entry['hashes'] = hashes
            elif isinstance(static.get('hashes'), dict):
                entry['hashes'] = static['hashes']
        fingerprint = hashlib.sha256(
            json.dumps(entry, sort_keys=True, separators=(',', ':')).encode()
        ).hexdigest()
        return entry, fingerprint, parsed_external or telegram_parts

    def source_add(self, owner, source_id, project):
        entry, _fingerprint, parsed = self._managed_source_entry_for_add(owner, source_id, project)
        provider = (
            parsed.provider if hasattr(parsed, 'provider')
            else parsed if parsed == 'document' else 'telegram'
        )
        metadata = {'hashes': entry['hashes']} if provider == 'telegram' else {}
        encoded_metadata = json.dumps(metadata, sort_keys=True, separators=(',', ':'))
        current = self.db.execute(
            'SELECT metadata FROM managed_sources WHERE owner=? AND source=? AND project=?',
            (owner, source_id, project),
        ).fetchone()
        if current is not None and current['metadata'] != encoded_metadata:
            active = self.db.execute(
                "SELECT * FROM requests WHERE owner=? AND source=? AND operation IN ('ingest','embed')",
                (owner, source_id),
            ).fetchall()
            if any(self.status(row)['status'] not in TERMINAL for row in active):
                raise Refused('SOURCE_BUSY')
        with self.db:
            self.db.execute(
                'INSERT INTO managed_sources(owner,source,project,provider,metadata,added) '
                'VALUES(?,?,?,?,?,?) ON CONFLICT(owner,source,project) DO UPDATE SET '
                'provider=excluded.provider,metadata=excluded.metadata,added=excluded.added',
                (owner, source_id, project, provider, encoded_metadata, timestamp()),
            )
        return {'source_id': source_id, 'project': entry['project'],
                'provider': provider, 'registered': True}

    def _managed_source_entry_for_add(self, owner, source_id, project):
        if not isinstance(source_id, str):
            raise Refused('UNSUPPORTED_SOURCE')
        if not isinstance(project, str) or SLUG_RE.fullmatch(project) is None:
            raise Refused('INVALID_PROJECT')
        if not self._project_granted(owner, project):
            raise Refused('PROJECT_NOT_ALLOWED')
        catalog = self.worker_api('project-catalog', mode='list')
        projects = catalog.get('projects', []) if isinstance(catalog, dict) else []
        if not any(isinstance(item, dict) and item.get('slug') == project for item in projects):
            raise Refused('PROJECT_NOT_FOUND')
        parsed = parse_source_id(source_id)
        telegram_parts = telegram_export_source(source_id)
        document_match = DOCUMENT_SOURCE_RE.fullmatch(source_id)
        if parsed is None and telegram_parts is None and document_match is None:
            raise Refused('UNSUPPORTED_SOURCE')
        entry = {'project': project}
        if document_match is not None:
            try:
                details = self.worker_api(
                    'document-source-overview', source_id=source_id, project=project,
                )
            except JobsError:
                raise Refused('DOCUMENT_SOURCE_UNAVAILABLE') from None
            if (not isinstance(details, dict) or details.get('source_id') != source_id
                    or details.get('project') != project or not details.get('document_id')
                    or not isinstance(details.get('versions'), list)):
                raise Refused('DOCUMENT_SOURCE_UNAVAILABLE')
            entry.update({
                'document_id': details['document_id'],
                'versions': details['versions'],
            })
            fingerprint = hashlib.sha256(json.dumps(
                entry, sort_keys=True, separators=(',', ':'),
            ).encode()).hexdigest()
            return entry, fingerprint, 'document'
        if telegram_parts is not None:
            from kiber_analyst.telegram_ingest import inspect_export

            export_path = self.root / 'imports' / telegram_parts[0] / telegram_scope_directory(telegram_parts[1])
            try:
                export = inspect_export(
                    export_path,
                    root=self.root / 'imports',
                    max_jsonl_bytes=CONTROL_FILE_MAX_BYTES,
                )
            except Exception:
                raise Refused('TELEGRAM_EXPORT_UNAVAILABLE') from None
            expected_topic = int(telegram_parts[1]) if telegram_parts[1] is not None else None
            if (export.chat_id != telegram_parts[0] or export.topic_id != expected_topic):
                raise Refused('TELEGRAM_EXPORT_MISMATCH')
            if (export.messages_size > CONTROL_FILE_MAX_BYTES
                    or export.services_size > CONTROL_FILE_MAX_BYTES
                    or export.manifest_size > CONTROL_FILE_MAX_BYTES
                    or export.services_manifest_size > SERVICES_MANIFEST_MAX_BYTES):
                raise Refused('TELEGRAM_EXPORT_TOO_LARGE')
            entry['hashes'] = {
                'messages.jsonl': export.message_sha256,
                'services.jsonl': export.service_sha256,
                'manifest.json': export.manifest_sha256,
            }
        fingerprint = hashlib.sha256(
            json.dumps(entry, sort_keys=True, separators=(',', ':')).encode()
        ).hexdigest()
        return entry, fingerprint, parsed or telegram_parts

    def source_list(self, owner, project=None):
        static_sources = {
            (source_id, entry.get('project'), source_id.split(':', 1)[0])
            for source_id, entry in self.sources.items()
            if isinstance(entry, dict) and isinstance(entry.get('project'), str)
        }
        if project is not None:
            if not isinstance(project, str) or SLUG_RE.fullmatch(project) is None:
                raise Refused('INVALID_PROJECT')
            has_static_source = any(record[1] == project for record in static_sources)
            if self.project_policy is not None:
                try:
                    # Listing is a read operation: a reader grant is enough.
                    # Historical broker grants do not survive revocation of
                    # the live project policy.
                    project_readable = project in self._accessible_projects()
                except Refused:
                    # Preserve the exact configured-source visibility of the
                    # legacy static registry during policy-service outages.
                    if not has_static_source:
                        raise
                    project_readable = False
                if not project_readable and not has_static_source:
                    raise Refused('PROJECT_NOT_ALLOWED')
            else:
                project_readable = self._project_granted(owner, project)
                if not project_readable and not has_static_source:
                    raise Refused('PROJECT_NOT_ALLOWED')
            static_projects = {project}
            # A legacy static source is authority for that configured source
            # only. Its presence must not make managed registrations in the
            # same project visible without a project grant.
            managed_projects = {project} if project_readable else set()
        else:
            if self.project_policy is not None:
                # A project grant row is a historical broker record, not an
                # authorization source once the installation has a live
                # project policy.  Resolve every source against current rights.
                try:
                    visible_projects = self._accessible_projects()
                except Refused:
                    # Static entries are explicit per-source grants. Keep
                    # those exact entries available without leaking managed
                    # registrations when the policy database is unavailable.
                    visible_projects = set()
                    managed_projects = set()
                else:
                    managed_projects = visible_projects
                static_projects = None
            else:
                grants = {row['project'] for row in self.db.execute(
                    'SELECT project FROM project_grants WHERE owner=?', (owner,),
                )}
                # Preserve the legacy static-source and broker-grant behavior
                # when no project policy is configured.
                static_projects = None  # Legacy registry entries remain per-source grants.
                managed_projects = self.authorized_projects | grants
        if static_projects is not None:
            static_sources = {
                record for record in static_sources if record[1] in static_projects
            }
        records = set(static_sources)
        records.update(
            (row['source'], row['project'], row['provider'])
            for row in self.db.execute(
                'SELECT source,project,provider FROM managed_sources WHERE owner=?', (owner,),
            ) if row['project'] in managed_projects
        )
        return {'sources': [
            {'source_id': source_id, 'project': target, 'provider': provider}
            for source_id, target, provider in sorted(records)
        ]}

    def capabilities(self):
        return {'providers': {
            'github': {'operations': ['register', 'dry_run', 'ingest', 'retry', 'embed', 'status', 'search'],
                       'coverage': 'issues, pull requests, comments and available review/discussion endpoints'},
            'gitlab': {'operations': ['register', 'dry_run', 'ingest', 'retry', 'embed', 'status', 'search'],
                       'coverage': 'issues, merge requests, notes, discussions and available system events'},
            'gitverse': {'operations': ['register', 'dry_run', 'ingest', 'retry', 'embed', 'status', 'search'],
                         'coverage': 'issues, pull requests, comments and available reviews; unsupported endpoints remain partial'},
            'documents': {
                'operations': ['register', 'version_import', 'embed', 'status', 'search',
                               'get_document', 'get_citation'],
                'formats': ['txt', 'md', 'pdf', 'docx'],
                'version_scope': 'source and project; original bytes and extraction revisions are retained',
                'upload': 'bounded streaming Unix socket; peer UID, project rights, size and SHA-256 are checked',
                'status_values': ['undetermined', 'proposal', 'approved'],
                'default_search': 'current extraction across all document statuses; status and historical version are explicit filters',
                'search_filters': ['document_id', 'document_version', 'document_status',
                                   'document_extraction_version'],
            },
            'telegram': {
                'operations': ['register_complete_group_or_topic_export',
                               'register_complete_topic_export', 'dry_run', 'ingest', 'retry',
                               'embed', 'status', 'search', 'asr_pilot', 'asr',
                               'asr_status', 'asr_retry', 'asr_cancel', 'embed_asr'],
                'asr_scope': 'registered Telegram group or topic in a currently granted project',
                'asr_commands': ['asr-status SOURCE_ID PROJECT',
                                 'asr-pilot SOURCE_ID PROJECT [LIMIT]',
                                 'asr SOURCE_ID PROJECT',
                                 'embed-asr SOURCE_ID PROJECT'],
                'scopes': {
                    'ingest_topic': True, 'ingest_group': True,
                    'asr_topic': True, 'asr_group': True,
                },
                'export': {'available_via_separate_interface': True,
                           'commands': ['export SOURCE_ID [MAX_FILE_SIZE]',
                                        'resume SOURCE_ID [MAX_FILE_SIZE]',
                                        'services SOURCE_ID', 'status SOURCE_ID',
                                        'budget SOURCE_ID', 'transfer SOURCE_ID',
                                        'transfer-status SOURCE_ID'],
                           'default_max_file_bytes': 104857600,
                           'max_file_bytes': 4000000000,
                           'commands_implemented_by': 'kiber-analyst-telegram-control',
                           'legacy_commands': ['kiber-analyst-telegram-export export',
                                               'kiber-analyst-telegram-export export-resume',
                                               'kiber-analyst-telegram-export export-services',
                                               'kiber-analyst-telegram-export export-status',
                                               'kiber-analyst-telegram-export export-budget',
                                               'kiber-analyst-telegram-export export-transfer',
                                               'kiber-analyst-telegram-export export-transfer-status'],
                           'invoked_by_kiber_broker': False},
                'ingest_requires': 'complete, unbounded group or topic export already staged in the fixed Telegram import directory',
            },
        }, 'project_operations': {
            'list': True, 'select_existing': True,
            'create': self.allow_project_create,
        },
            'unsupported': ['web', 'spreadsheets', 'presentations', 'images',
                            'unimplemented connectors']}

    def stage(self, source_id, entry, fingerprint, chat, topic, revision=""):
        # A media-resume checkpoint is an immutable input revision. Keep the
        # earlier stage intact and place each later checkpoint in its own tree.
        staging_fingerprint = (
            hashlib.sha256((fingerprint + revision).encode()).hexdigest()
            if revision else fingerprint
        )
        with contextlib.ExitStack() as stack:
            fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            stack.callback(os.close, fd)
            private(os.fstat(fd), directory=True)
            source = stack.enter_context(descend(fd, ['imports', chat, topic]))
            control_sizes = {}
            for name in CONTROLS:
                control_sizes[name], digest = _hash_input(source, name, CONTROL_FILE_MAX_BYTES)
                if digest != entry['hashes'][name]:
                    raise Refused('HASH_MISMATCH')
            source_path = self.root / 'imports' / chat / topic
            try:
                from kiber_analyst.telegram_ingest import inspect_export

                source_export = inspect_export(
                    source_path, root=self.root / 'imports',
                    max_jsonl_bytes=CONTROL_FILE_MAX_BYTES,
                )
            except Exception:
                raise Refused('DATA_MISMATCH') from None
            if (source_export.message_sha256 != entry['hashes']['messages.jsonl']
                    or source_export.service_sha256 != entry['hashes']['services.jsonl']
                    or source_export.manifest_sha256 != entry['hashes']['manifest.json']):
                raise Refused('HASH_MISMATCH')
            if (source_export.messages_size > CONTROL_FILE_MAX_BYTES
                    or source_export.services_size > CONTROL_FILE_MAX_BYTES
                    or source_export.manifest_size > CONTROL_FILE_MAX_BYTES
                    or source_export.services_manifest_size > SERVICES_MANIFEST_MAX_BYTES):
                raise Refused('TELEGRAM_EXPORT_TOO_LARGE')
            manifest_bytes = read_input(source, 'manifest.json', 4 * 1024**2)
            services_manifest_bytes = read_input(
                source, 'services_manifest.json', SERVICES_MANIFEST_MAX_BYTES,
            )
            service_meta = json.loads(services_manifest_bytes)
            if (service_meta.get('source_id') != source_id
                    or service_meta.get('services_sha256') != entry['hashes']['services.jsonl']
                    or service_meta.get('complete') is not True):
                raise Refused('DATA_MISMATCH')
            if json.loads(manifest_bytes).get('source_id') != source_id:
                raise Refused('DATA_MISMATCH')
            services_manifest_sha = hashlib.sha256(services_manifest_bytes).hexdigest()
            controls_required = sum(control_sizes.values()) + len(services_manifest_bytes)
            filesystem = os.fstatvfs(fd)
            free_before_controls = filesystem.f_bavail * filesystem.f_frsize
            if free_before_controls < controls_required + RESERVE:
                raise Refused('INSUFFICIENT_SPACE')
            manifest_limit = _manifest_media_limit(manifest_bytes)
            base = stack.enter_context(descend(fd, ['imports', '.broker']))

            def rows_at(directory):
                return _iter_jsonl_input(directory, 'messages.jsonl')

            def media_at(directory):
                with open_input(directory, 'messages.jsonl') as stream:
                    yield from media_items(stream, manifest_limit)

            def merge(final):
                if not revision:
                    return
                with descend(source, ['media-resume']) as resumed:
                    checkpoint = read_input(resumed, 'status.json', 4 * 1024**2)
                    if hashlib.sha256(checkpoint).hexdigest() != revision:
                        raise Refused('RESUME_REVISION_CONFLICT')
                    resume_hashes = {
                        **entry['hashes'],
                        'services_manifest.json': services_manifest_sha,
                    }
                    records = resumed_photos(checkpoint, resume_hashes, rows_at(final))
                    publish_resume(
                        resumed, final, checkpoint, records,
                        media_source=source,
                    )

            destination = self.root / 'imports' / '.broker' / staging_fingerprint / chat / topic
            try:
                with descend(base, [staging_fingerprint, chat, topic]) as final:
                    for name in CONTROLS:
                        _size, digest = _hash_input(final, name, CONTROL_FILE_MAX_BYTES)
                        if digest != entry['hashes'][name]:
                            raise Refused('HASH_MISMATCH')
                    existing_services = json.loads(read_input(
                        final, 'services_manifest.json', SERVICES_MANIFEST_MAX_BYTES,
                    ))
                    if (existing_services.get('source_id') != source_id
                            or existing_services.get('services_sha256') != entry['hashes']['services.jsonl']
                            or existing_services.get('complete') is not True):
                        raise Refused('DATA_MISMATCH')
                    verify_media_files(final, media_at(final))
                    merge(final)
                    return destination
            except FileNotFoundError:
                # A partially missing existing final directory is never replaced.
                if staging_fingerprint in os.listdir(base):
                    raise Refused('DATA_MISMATCH') from None
            # Named children remain under the verified broker-owned directory.
            with tempfile.TemporaryDirectory(prefix='.stage-', dir=destination.parents[2]) as temporary:
                name = Path(temporary).name
                with descend(base, [name, chat, topic], create=True) as final:
                    for key in CONTROLS:
                        _copy_input(
                            source, key, final, entry['hashes'][key], CONTROL_FILE_MAX_BYTES,
                        )
                    _copy_input(
                        source, 'services_manifest.json', final, hashlib.sha256(
                            services_manifest_bytes
                        ).hexdigest(), SERVICES_MANIFEST_MAX_BYTES,
                    )
                    export_path = Path(temporary) / chat / topic
                    try:
                        staged_export = inspect_export(
                            export_path, root=Path(temporary),
                            max_jsonl_bytes=CONTROL_FILE_MAX_BYTES,
                        )
                    except Exception:
                        raise Refused('DATA_MISMATCH') from None
                    if (staged_export.message_sha256 != entry['hashes']['messages.jsonl']
                            or staged_export.service_sha256 != entry['hashes']['services.jsonl']
                            or staged_export.manifest_sha256 != entry['hashes']['manifest.json']):
                        raise Refused('HASH_MISMATCH')
                    media_bytes = sum(size for _rel, size, _digest in media_at(final))
                    free = os.fstatvfs(base)
                    # Recheck after controls were copied and before media. The
                    # earlier preflight ensures we never fill staging with
                    # control files before discovering the shortage.
                    required = media_bytes
                    if free.f_bavail * free.f_frsize < required + RESERVE:
                        raise Refused('INSUFFICIENT_SPACE')
                    copy_media(source, final, media_at(final))
                    merge(final)
                    os.fsync(final)
                with descend(base, [name, chat]) as parent:
                    os.fsync(parent)
                with descend(base, [name]) as parent:
                    os.fsync(parent)
                os.rename(name, staging_fingerprint, src_dir_fd=base, dst_dir_fd=base)
                os.fsync(base)
            return destination

    def asr_workspace(self, source_id, entry, staged, fingerprint, revision):
        """Build or reuse a private normalized ASR input from the staged export."""
        from kiber_analyst.telegram_ingest import prepare_export

        input_fingerprint = hashlib.sha256(json.dumps(
            {"source": fingerprint, "media_resume": revision},
            sort_keys=True, separators=(",", ":"),
        ).encode()).hexdigest()
        workspace_name = 'asr-input-' + input_fingerprint[:20]
        chat = source_id.split(':')[1]
        with contextlib.ExitStack() as stack:
            root_fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            stack.callback(os.close, root_fd)
            relative = staged.relative_to(self.root).parts
            source_fd = stack.enter_context(descend(root_fd, list(relative)))
            try:
                workspace_fd = stack.enter_context(descend(source_fd, [workspace_name]))
                plan_data = read_input(workspace_fd, 'asr-plan.json', ASR_PLAN_MAX_BYTES)
                plan = _validated_asr_plan(json.loads(plan_data), source_id, input_fingerprint)
                with descend(workspace_fd, ['normalized']) as normalized_fd:
                    _normalized_size, normalized_sha = _hash_input(
                        normalized_fd, 'messages.jsonl', CONTROL_FILE_MAX_BYTES,
                    )
                    if normalized_sha != plan['normalized_sha256']:
                        raise Refused('ASR_WORKSPACE_CONFLICT')
                with descend(workspace_fd, ['unpacked']) as unpacked_fd:
                    for item in plan['files']:
                        media_parts = parts(item['media_path'])
                        with descend(unpacked_fd, media_parts[:-1]) as parent:
                            with open_input(parent, media_parts[-1]) as stream:
                                if (os.fstat(stream.fileno()).st_size != item['size_bytes']
                                        or hashlib.file_digest(stream, 'sha256').hexdigest() != item['sha256']):
                                    raise Refused('ASR_WORKSPACE_CONFLICT')
                return plan, staged / workspace_name
            except FileNotFoundError:
                if workspace_name in os.listdir(source_fd):
                    raise Refused('ASR_WORKSPACE_CONFLICT') from None

            temporary = '.asr-' + uuid.uuid4().hex
            os.mkdir(temporary, 0o700, dir_fd=source_fd)
            try:
                with descend(source_fd, [temporary]) as temp_fd:
                    temp_path = staged / temporary
                    prepare_export(
                        staged,
                        temp_path,
                        root=self.root / 'imports',
                    )
                    normalized_path = temp_path / 'normalized' / 'messages.jsonl'
                    normalized_info = normalized_path.lstat()
                    if (not stat.S_ISREG(normalized_info.st_mode)
                            or normalized_info.st_nlink != 1
                            or stat.S_IMODE(normalized_info.st_mode) != 0o600):
                        raise Refused('ASR_INPUT_UNSAFE')
                    total_audio = 0
                    skipped = {}
                    copies = []
                    eligible = []
                    with descend(temp_fd, ['normalized']) as normalized_fd:
                        records_stream = _iter_jsonl_input(normalized_fd, 'messages.jsonl')
                        for record in records_stream:
                            media_type = record.get('media_type')
                            if not isinstance(media_type, str) or media_type.lower() not in ASR_AUDIO_TYPES:
                                continue
                            total_audio += 1
                            message_id = str(record.get('message_id', ''))
                            media_path = record.get('media_path')
                            metadata = record.get('meta')
                            media_export = metadata.get('media_export', {}) if isinstance(metadata, dict) else {}
                            declared_size = media_export.get('size') if isinstance(media_export, dict) else None
                            if not isinstance(media_path, str) or not media_path:
                                reason = 'over_100_MiB' if type(declared_size) is int and declared_size > ASR_MAX_MEDIA_BYTES else 'missing_media'
                                skipped[reason] = skipped.get(reason, 0) + 1
                                continue
                            relative_media = parts(media_path)
                            if (len(relative_media) != 3
                                    or relative_media[0] not in {'media', 'media-resume'}
                                    or relative_media[1] != message_id):
                                raise Refused('ASR_MEDIA_PATH_UNSAFE')
                            if PurePosixPath(media_path).suffix.lower() not in ASR_AUDIO_EXTENSIONS:
                                skipped['unsupported_format'] = skipped.get('unsupported_format', 0) + 1
                                continue
                            try:
                                with descend(source_fd, relative_media[:-1]) as parent:
                                    with open_input(parent, relative_media[-1]) as stream:
                                        size = os.fstat(stream.fileno()).st_size
                                        if not 0 < size <= ASR_MAX_MEDIA_BYTES:
                                            reason = 'over_100_MiB' if size > ASR_MAX_MEDIA_BYTES else 'missing_media'
                                            skipped[reason] = skipped.get(reason, 0) + 1
                                            continue
                                        if size > ASR_MAX_FILE_BYTES:
                                            skipped['provider_file_limit'] = skipped.get('provider_file_limit', 0) + 1
                                            continue
                                        digest = hashlib.file_digest(stream, 'sha256').hexdigest()
                            except FileNotFoundError:
                                skipped['missing_media'] = skipped.get('missing_media', 0) + 1
                                continue
                            if type(declared_size) is int and declared_size != size:
                                raise Refused('ASR_MEDIA_SIZE_MISMATCH')
                            declared_hash = media_export.get('sha256') if isinstance(media_export, dict) else None
                            if isinstance(declared_hash, str) and declared_hash != digest:
                                raise Refused('ASR_MEDIA_HASH_MISMATCH')
                            external_ref = f'tg:{chat}:{message_id}'
                            copies.append((relative_media, size, digest))
                            eligible.append({
                                'external_ref': external_ref,
                                'message_id': message_id,
                                'media_type': media_type.lower(),
                                'media_path': media_path,
                                'size_bytes': size,
                                'sha256': digest,
                            })

                    free = os.fstatvfs(source_fd)
                    required = sum(size for _path, size, _digest_value in copies)
                    if free.f_bavail * free.f_frsize < required + RESERVE:
                        raise Refused('INSUFFICIENT_SPACE')

                    normalized_fd = stack.enter_context(descend(temp_fd, ['normalized']))
                    eligible_ids = {item['message_id'] for item in eligible}
                    filtered_digest = hashlib.sha256()
                    filtered_fd = os.open(
                        '.asr-messages.jsonl', os.O_WRONLY | os.O_CREAT | os.O_EXCL
                        | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600, dir_fd=normalized_fd,
                    )
                    try:
                        with os.fdopen(filtered_fd, 'wb') as filtered_stream:
                            for record in _iter_jsonl_input(normalized_fd, 'messages.jsonl'):
                                if str(record.get('message_id', '')) not in eligible_ids:
                                    continue
                                encoded = (json.dumps(record, ensure_ascii=False,
                                                      separators=(',', ':')) + '\n').encode('utf-8')
                                filtered_stream.write(encoded)
                                filtered_digest.update(encoded)
                            filtered_stream.flush()
                            os.fsync(filtered_stream.fileno())
                    except BaseException:
                        with contextlib.suppress(FileNotFoundError):
                            os.unlink('.asr-messages.jsonl', dir_fd=normalized_fd)
                        raise
                    os.rename('.asr-messages.jsonl', 'messages.jsonl',
                              src_dir_fd=normalized_fd, dst_dir_fd=normalized_fd)
                    os.fsync(normalized_fd)
                    unpacked_fd = stack.enter_context(descend(temp_fd, ['unpacked'], create=True))
                    copy_media(source_fd, unpacked_fd, copies)
                    run_id = 'ka-' + input_fingerprint[:28]
                    plan = {
                        'version': 2,
                        'source_id': source_id,
                        'input_fingerprint': input_fingerprint,
                        'run_id': run_id,
                        'normalized_sha256': filtered_digest.hexdigest(),
                        'files_total': total_audio,
                        'files_eligible': len(eligible),
                        'files_skipped': sum(skipped.values()),
                        'skipped_by_reason': skipped,
                        'files': eligible,
                    }
                    plan = _validated_asr_plan(plan, source_id, input_fingerprint)
                    plan_data = (json.dumps(plan, sort_keys=True, separators=(',', ':')) + '\n').encode()
                    if len(plan_data) > ASR_PLAN_MAX_BYTES:
                        raise Refused('ASR_PLAN_TOO_LARGE')
                    write_file(temp_fd, 'asr-plan.json', plan_data)
                    os.fsync(temp_fd)
                os.rename(temporary, workspace_name, src_dir_fd=source_fd, dst_dir_fd=source_fd)
                os.fsync(source_fd)
            except BaseException:
                with contextlib.suppress(FileNotFoundError):
                    shutil.rmtree(temporary, dir_fd=source_fd)
                raise
        return plan, staged / workspace_name

    def _asr_source_scope(self, owner, source_id, project=None):
        if project is None:
            entry, fingerprint, chat, topic = self.source(source_id)
            configured_project = entry.get('project')
            if (not isinstance(configured_project, str)
                    or not self._project_granted(owner, configured_project)):
                raise Refused('PROJECT_NOT_ALLOWED')
            if entry.get('asr_enabled') is not True:
                raise Refused('ASR_NOT_ENABLED')
            scope = 'static'
        else:
            if not isinstance(project, str) or SLUG_RE.fullmatch(project) is None:
                raise Refused('INVALID_PROJECT')
            if not self._project_granted(owner, project):
                raise Refused('PROJECT_NOT_ALLOWED')
            registered = self.db.execute(
                'SELECT 1 FROM managed_sources WHERE owner=? AND source=? AND project=?',
                (owner, source_id, project),
            ).fetchone()
            if registered is None:
                raise Refused('SOURCE_NOT_REGISTERED')
            entry, fingerprint, parsed = self._managed_source_entry(owner, source_id, project)
            if not isinstance(parsed, tuple) or len(parsed) != 2:
                raise Refused('ASR_SCOPE_REQUIRED')
            chat, topic_id = parsed
            topic = telegram_scope_directory(topic_id)
            scope = 'managed'
        if (telegram_export_source(source_id) is None or chat is None
                or not isinstance(topic, str) or not topic):
            raise Refused('ASR_SCOPE_REQUIRED')
        return entry, fingerprint, chat, topic, scope

    def asr_overview(self, source_id, project):
        try:
            result = self.worker_api(
                'asr-source-overview', source_id=source_id, project=project
            )
        except JobsError:
            raise Refused('ASR_STATUS_UNAVAILABLE') from None
        if not isinstance(result, dict) or result.get('documents') != 1:
            raise Refused('INGEST_REQUIRED')
        return result

    def source_asr_status(self, owner, source_id, project=None):
        entry, _fingerprint, _chat, _topic, _scope = self._asr_source_scope(
            owner, source_id, project,
        )
        overview = self.asr_overview(source_id, entry['project'])
        return {
            key: overview.get(key)
            for key in ASR_STATUS_FIELDS
        }

    @staticmethod
    def _asr_family(operation):
        if operation in ASR_TRANSCRIPTION_OPERATIONS:
            return 'transcription'
        if operation in ASR_EMBEDDING_OPERATIONS:
            return 'embedding'
        return None

    def _active_asr_request(self, source, project, _family, *, exclude_request_id=None):
        """Find or lazily reserve the single active ASR slot across request owners."""
        operations = ASR_REQUEST_OPERATIONS
        placeholders = ','.join('?' for _ in operations)
        for _ in range(3):
            slots = self.db.execute(
                'SELECT request_id FROM asr_operation_slots WHERE project=? AND source=?',
                (project, source),
            ).fetchall()
            candidates = []
            for slot in slots:
                slotted = self.db.execute(
                    'SELECT * FROM requests WHERE id=?', (slot['request_id'],),
                ).fetchone()
                if slotted is not None:
                    candidates.append(slotted)
            candidates.extend(self.db.execute(
                f'SELECT * FROM requests WHERE source=? AND operation IN ({placeholders}) '
                'ORDER BY created,id', (source, *sorted(operations)),
            ).fetchall())
            seen = set()
            for row in candidates:
                if row['id'] in seen or row['id'] == exclude_request_id:
                    continue
                seen.add(row['id'])
                if self._argv_project(json.loads(row['argv'])) != project:
                    continue
                if self.status(row)['status'] in TERMINAL:
                    continue
                with self.db:
                    current_slots = self.db.execute(
                        'SELECT request_id FROM asr_operation_slots WHERE project=? AND source=?',
                        (project, source),
                    ).fetchall()
                    active_slot = next((item for item in current_slots
                                        if item['request_id'] == row['id']), None)
                    if not current_slots:
                        operation_family = self._asr_family(row['operation'])
                        self.db.execute(
                            'INSERT OR IGNORE INTO asr_operation_slots '
                            '(project,source,family,request_id,owner,operation,fingerprint,created) '
                            'VALUES(?,?,?,?,?,?,?,?)',
                            (project, source, operation_family, row['id'], row['owner'],
                             row['operation'], row['fingerprint'], timestamp()),
                        )
                        active_slot = self.db.execute(
                            'SELECT request_id FROM asr_operation_slots '
                            'WHERE project=? AND source=? AND request_id=?',
                            (project, source, row['id']),
                        ).fetchone()
                if active_slot is not None:
                    return row
                break
            else:
                return None
        # A concurrent broker won the slot while we were reconciling a legacy
        # active request. Return only the active record; callers expose no IDs
        # unless it is their own exact repeat.
        slots = self.db.execute(
            'SELECT request_id FROM asr_operation_slots WHERE project=? AND source=?',
            (project, source),
        ).fetchall()
        if not slots or all(slot['request_id'] == exclude_request_id for slot in slots):
            return None
        for slot in slots:
            row = self.db.execute(
                'SELECT * FROM requests WHERE id=?', (slot['request_id'],),
            ).fetchone()
            if (row is not None and row['id'] != exclude_request_id
                    and self.status(row)['status'] not in TERMINAL):
                return row
        return None

    @staticmethod
    def _same_asr_request(row, owner, operation, fingerprint):
        return (row['owner'] == owner and row['operation'] == operation
                and row['fingerprint'] == fingerprint)

    def source_asr(self, owner, source_id, project=None, *, mode='auto', pilot_limit=9):
        entry, fingerprint, chat, topic, scope = self._asr_source_scope(
            owner, source_id, project,
        )
        revision = media_revision(self.root, chat, topic)
        staged = self.stage(source_id, entry, fingerprint, chat, topic, revision)
        plan, workspace = self.asr_workspace(
            source_id, entry, staged, fingerprint, revision
        )
        overview = self.asr_overview(source_id, entry['project'])
        completed = set(overview.get('completed_refs', []))
        failed = set(overview.get('failed_refs', []))
        pending_files = [item for item in plan['files']
                         if item['external_ref'] not in completed | failed]
        voice_refs = [item['external_ref'] for item in plan['files']
                      if item['media_type'] in ASR_VOICE_TYPES]
        unresolved_voice = [ref for ref in voice_refs if ref not in completed | failed]
        if mode == 'pilot':
            phase = 'asr_pilot'
            # A pilot is a bounded sample of any eligible audio input. Telegram
            # exports commonly classify voice-note files as "audio" rather
            # than "voice_message"; excluding those could report success
            # without creating a worker request.
            selected = [item['external_ref'] for item in pending_files[:pilot_limit]]
        elif mode == 'full':
            phase = 'asr_full'
            selected = [item['external_ref'] for item in pending_files]
        elif unresolved_voice:
            phase = 'asr_pilot'
            selected = unresolved_voice
        else:
            phase = 'asr_full'
            selected = [item['external_ref'] for item in pending_files]
        if not selected:
            if mode == 'pilot':
                return {
                    'status': 'not_started',
                    'reason_code': ('ASR_NO_ELIGIBLE_FILES' if not plan['files']
                                    else 'ASR_NO_PENDING_FILES'),
                    'source_id': source_id,
                    'project': entry['project'],
                    'files_total': plan['files_total'],
                    'files_eligible': plan['files_eligible'],
                    'files_selected': 0,
                    'files_pending': len(pending_files),
                    'files_done': overview['files_done'],
                    'files_failed': overview['files_failed'],
                    'files_skipped': plan['files_skipped'],
                    'skip_reasons': plan['skipped_by_reason'],
                    'segments': overview['segments'], 'empty': overview['empty'],
                }
            return {
                'status': ('partial' if overview['files_failed'] else
                           'complete'),
                'source_id': source_id,
                'project': entry['project'],
                'files_total': plan['files_total'],
                'files_done': overview['files_done'],
                'files_failed': overview['files_failed'],
                'files_skipped': plan['files_skipped'],
                'skip_reasons': plan['skipped_by_reason'],
                'segments': overview['segments'], 'empty': overview['empty'],
            }

        def submit_result(row):
            return {
                **self.dispatch(row), 'source_id': source_id, 'phase': phase,
                'project': entry['project'],
                'files_total': plan['files_total'], 'files_selected': len(selected),
                'files_skipped': plan['files_skipped'],
                'skip_reasons': plan['skipped_by_reason'],
            }

        operation = f'managed_{phase}' if scope == 'managed' else phase
        payload = {
            'source_id': source_id,
            'input_fingerprint': plan['input_fingerprint'],
            'phase': phase,
            'project': entry['project'],
            'scope': scope,
            'selected_refs': selected,
        }
        request_fingerprint = hashlib.sha256(json.dumps(
            payload, sort_keys=True, separators=(',', ':')
        ).encode()).hexdigest()
        row = self.db.execute(
            'SELECT * FROM requests WHERE owner=? AND source=? AND fingerprint=? AND operation=?',
            (owner, source_id, request_fingerprint, operation),
        ).fetchone()
        if row:
            active = self._active_asr_request(
                source_id, entry['project'], 'transcription',
            )
            if active is not None and active['id'] != row['id']:
                raise Refused('ASR_ACTIVE')
            return submit_result(row)
        argv = ['telegram', 'asr', '--job', str(workspace), '--project', entry['project'],
                '--load-results', '--run-id', plan['run_id']]
        for ref in selected:
            argv.extend(['--external-ref', ref])
        now = timestamp()
        request_id = str(uuid.uuid4())
        active = self._active_asr_request(
            source_id, entry['project'], 'transcription',
        )
        if active is not None:
            if self._same_asr_request(active, owner, operation, request_fingerprint):
                return submit_result(active)
            raise Refused('ASR_ACTIVE')
        self.db.execute('BEGIN IMMEDIATE')
        try:
            slot = self.db.execute(
                'SELECT request_id FROM asr_operation_slots WHERE project=? AND source=?',
                (entry['project'], source_id),
            ).fetchone()
            if slot is not None:
                active_row = self.db.execute(
                    'SELECT * FROM requests WHERE id=?', (slot['request_id'],),
                ).fetchone()
                if (active_row is not None and self._same_asr_request(
                        active_row, owner, operation, request_fingerprint)):
                    self.db.rollback()
                    return submit_result(active_row)
                raise Refused('ASR_ACTIVE')
            self.db.execute(
                'INSERT INTO requests(id,owner,source,fingerprint,operation,argv,created,updated) VALUES(?,?,?,?,?,?,?,?)',
                (request_id, owner, source_id, request_fingerprint, operation,
                 json.dumps(argv), now, now),
            )
            self.db.execute(
                'INSERT INTO asr_request_meta(request_id,input_fingerprint,run_id,phase,selected_refs_json) VALUES(?,?,?,?,?)',
                (request_id, plan['input_fingerprint'], plan['run_id'], phase,
                 json.dumps(selected, separators=(',', ':'))),
            )
            self.db.execute(
                'INSERT INTO asr_operation_slots '
                '(project,source,family,request_id,owner,operation,fingerprint,created) '
                'VALUES(?,?,?,?,?,?,?,?)',
                (entry['project'], source_id, 'transcription', request_id, owner,
                 operation, request_fingerprint, now),
            )
            self.db.commit()
        except BaseException:
            if self.db.in_transaction:
                self.db.rollback()
            raise
        return submit_result(self.row(owner, request_id))

    def source_embed_asr(self, owner, source_id, project=None):
        entry, fingerprint, _chat, _topic, scope = self._asr_source_scope(
            owner, source_id, project,
        )
        active = self._active_asr_request(source_id, entry['project'], 'embedding')
        if active is not None and active['operation'] in ASR_TRANSCRIPTION_OPERATIONS:
            raise Refused('ASR_ACTIVE')
        overview = self.asr_overview(source_id, entry['project'])
        request_fingerprint = asr_embed_fingerprint(
            source_id, fingerprint, overview.get('revision'), entry['project'],
            scope=scope,
        )
        operation = 'managed_asr_embed' if scope == 'managed' else 'asr_embed'
        row = self.db.execute(
            'SELECT * FROM requests WHERE owner=? AND source=? AND fingerprint=? AND operation=?',
            (owner, source_id, request_fingerprint, operation),
        ).fetchone()
        if active is not None:
            if row is not None and active['id'] == row['id']:
                return self.dispatch(active)
            if self._same_asr_request(active, owner, operation, request_fingerprint):
                return self.dispatch(active)
            raise Refused('ASR_ACTIVE')
        if (overview.get('files_done', 0) < 1 or overview.get('files_pending', 0) != 0
                or overview.get('files_failed', 0) != 0):
            raise Refused('ASR_INCOMPLETE')
        if (type(overview.get('embedding_segments_total')) is int
                and type(overview.get('embedding_segments_pending')) is int
                and overview['embedding_segments_pending'] == 0):
            return {
                'status': 'complete', 'source_id': source_id,
                'project': entry['project'],
                'embedding_segments_total': overview['embedding_segments_total'],
                'embedding_segments_done': overview.get('embedding_segments_done', 0),
                'embedding_segments_pending': 0,
            }
        if row:
            return self.dispatch(row)
        argv = ['asr', 'embed', '--all-runs', '--project', entry['project'],
                '--source-id', source_id]
        now = timestamp()
        request_id = str(uuid.uuid4())
        self.db.execute('BEGIN IMMEDIATE')
        try:
            slot = self.db.execute(
                'SELECT request_id FROM asr_operation_slots WHERE project=? AND source=?',
                (entry['project'], source_id),
            ).fetchone()
            if slot is not None:
                active_row = self.db.execute(
                    'SELECT * FROM requests WHERE id=?', (slot['request_id'],),
                ).fetchone()
                if (active_row is not None and self._same_asr_request(
                        active_row, owner, operation, request_fingerprint)):
                    self.db.rollback()
                    return self.dispatch(active_row)
                raise Refused('ASR_ACTIVE')
            self.db.execute(
                'INSERT INTO requests(id,owner,source,fingerprint,operation,argv,created,updated) VALUES(?,?,?,?,?,?,?,?)',
                (request_id, owner, source_id, request_fingerprint, operation,
                 json.dumps(argv), now, now),
            )
            self.db.execute(
                'INSERT INTO asr_operation_slots '
                '(project,source,family,request_id,owner,operation,fingerprint,created) '
                'VALUES(?,?,?,?,?,?,?,?)',
                (entry['project'], source_id, 'embedding', request_id, owner,
                 operation, request_fingerprint, now),
            )
            self.db.commit()
        except BaseException:
            if self.db.in_transaction:
                self.db.rollback()
            raise
        return self.dispatch(self.row(owner, request_id))

    def row(self, owner, request_id):
        row = self.db.execute('SELECT * FROM requests WHERE id=? AND owner=?',
                              (request_id, owner)).fetchone()
        if row is None:
            raise Refused('REQUEST_NOT_FOUND')
        return row

    def dispatch(self, row):
        # Serialize the check-submit-bind sequence across broker processes.
        # The stable idempotency key protects the worker queue after a broker
        # crash; the SQLite write lock also prevents two live callers from
        # submitting the same active request concurrently.
        self.db.execute('BEGIN IMMEDIATE')
        try:
            current = self.db.execute(
                'SELECT * FROM requests WHERE id=?', (row['id'],),
            ).fetchone()
            if current is None:
                raise Refused('REQUEST_NOT_FOUND')
            attempt = self.db.execute(
                'SELECT job_id FROM attempts WHERE request_id=? AND attempt=?',
                (current['id'], current['attempt']),
            ).fetchone()
            if attempt:
                job_id = attempt['job_id']
            else:
                if current['state'] in {'cancel_pending', 'cancelled'}:
                    raise Refused('CANCEL_PENDING' if current['state'] == 'cancel_pending'
                                  else 'REQUEST_CANCELLED')
                key = f"broker:{current['id']}:{current['attempt']}"
                submitted = self.submit(json.loads(row['argv']), idempotency_key=key)
                job_id = identifier(submitted['job_id'])
                now = timestamp()
                self.db.execute(
                    'INSERT INTO attempts(request_id,attempt,job_id,bound) VALUES(?,?,?,?)',
                    (current['id'], current['attempt'], job_id, now),
                )
                self.db.execute(
                    "UPDATE requests SET state='queued',updated=? WHERE id=? AND attempt=? "
                    "AND state NOT IN ('cancel_pending','cancelled')",
                    (now, current['id'], current['attempt']),
                )
            self.db.commit()
        except BaseException:
            if self.db.in_transaction:
                self.db.rollback()
            raise
        return {'request_id': current['id'], 'job_id': job_id, 'attempt': current['attempt']}

    def status(self, row):
        current = self.db.execute(
            'SELECT * FROM requests WHERE id=?', (row['id'],),
        ).fetchone()
        if current is None:
            raise Refused('REQUEST_NOT_FOUND')
        row = current
        inherited = self.db.execute(
            'SELECT completed_batches FROM embed_renewals WHERE request_id=?', (row['id'],),
        ).fetchone()
        inherited_batches = inherited[0] if inherited else 0
        attempt = self.db.execute('SELECT job_id FROM attempts WHERE request_id=? AND attempt=?',
                                  (row['id'], row['attempt'])).fetchone()
        if attempt is None:
            unbound_state = (row['state'] if row['state'] in {'cancel_pending', 'cancelled'}
                             else 'submitting')
            return {'status': unbound_state, 'counts': {}, 'error_code': None,
                    'attempt': row['attempt'], 'last_error_code': None,
                    'next_retry_at': None, 'profile_scope': None,
                    'retry_reason': None, 'retry_after_seconds': None,
                    'retryable': False, 'attempts_remaining': MAX_ATTEMPTS - row['attempt'],
                    'completed_batches': inherited_batches,
                    'created_at': row['created'], 'updated_at': row['updated']}
        jid = attempt['job_id']
        status = self.worker_api('status', job_id=jid)
        state = status['state']
        payload = self.worker_api('result', job_id=jid) if state in TERMINAL else status.get('progress', {})
        combined = {**status.get('progress', {}), **payload}
        counts = {k: combined[k] for k in COUNTS if type(combined.get(k)) is int and combined[k] >= 0}
        history = self.db.execute(
            'SELECT counts FROM attempts WHERE request_id=? AND attempt<?', (row['id'], row['attempt']),
        ).fetchall()
        completed_batches = inherited_batches + counts.get('completed_batches', 0) + sum(
            json.loads(previous['counts']).get('completed_batches', 0) for previous in history
        )
        category = (payload.get('error') or {}).get('category')
        if category == 'retry_exhausted':
            failures = [entry.get('category') for entry in
                        (payload.get('attempts') or {}).get('items', [])
                        if entry.get('status') != 'succeeded']
            if failures and all(c in RETRYABLE_ERRORS for c in failures):
                category = failures[-1]
        code = category if category in RETRYABLE_ERRORS else (
            'JOB_FAILED' if state == 'failed' else 'JOB_TIMED_OUT' if state == 'timed_out' else None
        )
        if row['operation'] == 'document_import' and state == 'failed':
            document_code = (payload.get('error') or {}).get('code')
            if category not in RETRYABLE_ERRORS and document_code in DOCUMENT_IMPORT_PUBLIC_CODES:
                code = document_code
        retryable_codes = RETRYABLE_ERRORS
        if row['operation'] == 'document_import':
            retryable_codes = RETRYABLE_ERRORS | DOCUMENT_IMPORT_RETRYABLE_CODES
        retryable = (
            state == 'failed' and code in retryable_codes
            and row['attempt'] < MAX_ATTEMPTS
        )
        now = timestamp()
        encoded = json.dumps(counts, sort_keys=True)
        changed = (state, json.loads(row['counts']), row['error_code']) != (row['state'], counts, code)
        self.db.execute('BEGIN IMMEDIATE')
        try:
            latest = self.db.execute(
                'SELECT * FROM requests WHERE id=?', (row['id'],),
            ).fetchone()
            if latest is None:
                raise Refused('REQUEST_NOT_FOUND')
            if latest['attempt'] != row['attempt']:
                historical = self.db.execute(
                    'SELECT state FROM attempts WHERE request_id=? AND attempt=?',
                    (row['id'], row['attempt']),
                ).fetchone()
                if historical is not None and historical['state'] in TERMINAL:
                    # Retrying requires a terminal snapshot. A delayed status
                    # from that old attempt must not rewrite its history.
                    self.db.commit()
                    return self.status(latest)
                # Preserve a still-active historical attempt without touching
                # the current request or its slot.
                self.db.execute(
                    'UPDATE attempts SET state=?,counts=?,error_code=?,checked=? '
                    'WHERE request_id=? AND attempt=?',
                    (state, encoded, code, now, row['id'], row['attempt']),
                )
                self.db.commit()
                return self.status(latest)
            preserve_authoritative_state = (
                (latest['state'] in TERMINAL and latest['state'] != state)
                or (latest['state'] == 'cancel_pending' and state != 'cancelled')
            )
            if preserve_authoritative_state:
                # A worker response started before a concurrent cancellation
                # must not undo the durable cancellation intent/tombstone.
                state = latest['state']
                counts = json.loads(latest['counts'])
                encoded = json.dumps(counts, sort_keys=True)
                code = latest['error_code']
                category = None
                payload = {}
                combined = {}
                completed_batches = inherited_batches + counts.get('completed_batches', 0) + sum(
                    json.loads(previous['counts']).get('completed_batches', 0)
                    for previous in history
                )
                changed = False
                status = {
                    **status, 'state': state, 'updated_at': latest['updated'],
                    'next_run_at': None, 'last_provider_error': {},
                }
            else:
                self.db.execute(
                    'UPDATE requests SET state=?,counts=?,error_code=?,updated=? '
                    'WHERE id=? AND attempt=?',
                    (state, encoded, code, now, row['id'], row['attempt']),
                )
                self.db.execute(
                    'UPDATE attempts SET state=?,counts=?,error_code=?,checked=? '
                    'WHERE request_id=? AND attempt=?',
                    (state, encoded, code, now, row['id'], row['attempt']),
                )
                if (state == 'cancelled' and latest['state'] != 'cancelled'
                        and row['operation'] in ASR_REQUEST_OPERATIONS):
                    cancelled_fingerprint = hashlib.sha256(
                        f"cancelled:{latest['fingerprint']}:{row['id']}".encode(),
                    ).hexdigest()
                    self.db.execute(
                        'UPDATE requests SET fingerprint=? WHERE id=? AND attempt=?',
                        (cancelled_fingerprint, row['id'], row['attempt']),
                    )
            if state in TERMINAL:
                self.db.execute(
                    'DELETE FROM asr_operation_slots WHERE request_id=?', (row['id'],),
                )
            self.db.commit()
        except BaseException:
            if self.db.in_transaction:
                self.db.rollback()
            raise
        provider_error = status.get('last_provider_error') or {}
        http_code = provider_error.get('http_code')
        provider_category = provider_error.get('category')
        last_error_code = code
        progress_error = combined.get('last_error_code')
        if isinstance(progress_error, str) and re.fullmatch(r'[A-Z][A-Z0-9_]{0,39}', progress_error):
            last_error_code = progress_error
        if type(http_code) is int and 400 <= http_code <= 599:
            last_error_code = f'HTTP_{http_code}'
        elif provider_category in PUBLIC_ERROR_CATEGORIES:
            last_error_code = provider_category
        scopes = [scope for scope in provider_error.get('scopes', [])
                  if isinstance(scope, str) and re.fullmatch(r'[a-z0-9_-]+:[a-z0-9:_-]{1,100}', scope)]
        reason = None
        if state in {'failed', 'waiting_retry', 'waiting_quota'}:
            if http_code == 429 or state == 'waiting_quota' or code == 'rate_limited':
                reason = 'quota'
            elif provider_category in {'network_error', 'network_timeout', 'request_timeout'}:
                reason = 'network'
            elif http_code or provider_category in PUBLIC_ERROR_CATEGORIES:
                reason = 'provider'
        retry_after = provider_error.get('retry_after_seconds') if reason else None
        return {'status': state, 'counts': counts, 'error_code': code,
                'attempt': row['attempt'], 'last_error_code': last_error_code,
                'retryable': retryable,
                'attempts_remaining': MAX_ATTEMPTS - row['attempt'],
                'completed_batches': completed_batches,
                'next_retry_at': status.get('next_run_at') if state in {'waiting_retry', 'waiting_quota'} else None,
                'profile_scope': scopes[0] if scopes else None,
                'retry_reason': reason,
                'retry_after_seconds': retry_after if type(retry_after) in (int, float) and 0 <= retry_after <= 99_999_999 else None,
                'created_at': row['created'], 'updated_at': status.get('updated_at', now if changed else row['updated'])}

    def safe_job_status(self, owner, request_id):
        row = self.row(owner, identifier(request_id))
        self._require_request_project(owner, row)
        report = self.status(row)
        managed = self.db.execute(
            'SELECT 1 FROM managed_sources WHERE owner=? AND source=? LIMIT 1',
            (owner, row['source']),
        ).fetchone() is not None
        # Preserve the established static Telegram status contract.
        if (parse_source_id(row['source']) is None and not managed
                and row['operation'] not in {'project-search', 'document_import'}):
            return report
        argv = json.loads(row['argv'])
        project = self._argv_project(argv)
        binding = self.db.execute(
            'SELECT job_id FROM attempts WHERE request_id=? AND attempt=?',
            (row['id'], report['attempt']),
        ).fetchone()
        report.update({'request_id': row['id'],
                       'job_id': binding['job_id'] if binding is not None else None})
        if project is not None:
            report['project'] = project
        if row['operation'] == 'ingest' and report['status'] in TERMINAL:
            job_id = report.get('job_id')
            if job_id:
                try:
                    payload = self.worker_api('result', job_id=job_id)
                except JobsError:
                    payload = {}
                if isinstance(payload, dict):
                    outcome = payload.get('status')
                    if outcome in {'done', 'partial', 'dry_run'}:
                        report['ingest_status'] = outcome
                    reasons = payload.get('partial_reasons')
                    if isinstance(reasons, list):
                        report['partial_reasons'] = [
                            value for value in reasons
                            if isinstance(value, str) and re.fullmatch(r'[a-z][a-z0-9_]{0,39}', value)
                        ][:20]
                    load = payload.get('load')
                    if isinstance(load, dict):
                        status = load.get('status')
                        if isinstance(status, str) and re.fullmatch(r'[a-z][a-z0-9_]{0,39}', status):
                            report['load_status'] = status
                        if type(load.get('rollback_confirmed')) is bool:
                            report['rollback_confirmed'] = load['rollback_confirmed']
                    counts = payload.get('counts')
                    if isinstance(counts, dict):
                        safe = {key: value for key, value in counts.items()
                                if key in COUNTS and type(value) is int and value >= 0}
                        report['counts'].update(safe)
        if row['operation'] == 'document_import' and report['status'] in TERMINAL:
            job_id = report.get('job_id')
            if job_id:
                try:
                    payload = self.worker_api('result', job_id=job_id)
                except JobsError:
                    payload = {}
                if isinstance(payload, dict):
                    extraction_status = payload.get('extraction_status')
                    if extraction_status in {'complete', 'partial'}:
                        report['extraction_status'] = extraction_status
                    if type(payload.get('dry_run')) is bool:
                        report['dry_run'] = payload['dry_run']
                    if type(payload.get('rollback_confirmed')) is bool:
                        report['rollback_confirmed'] = payload['rollback_confirmed']
                    error = payload.get('error')
                    diagnostic = error.get('diagnostic') if isinstance(error, dict) else None
                    if (
                        isinstance(error, dict)
                        and error.get('code') == 'STORAGE_WRITE_FAILED'
                        and isinstance(diagnostic, dict)
                        and diagnostic.get('stage') in DOCUMENT_STORAGE_ERROR_STAGES
                        and isinstance(diagnostic.get('errno'), str)
                        and re.fullmatch(r'[A-Z][A-Z0-9_]{0,31}', diagnostic['errno'])
                    ):
                        report['error_diagnostic'] = {
                            'stage': diagnostic['stage'],
                            'errno': diagnostic['errno'],
                        }
                    if payload.get('status') == 'partial':
                        report['worker_state'] = report['status']
                        report['status'] = 'partial'
                        report['error_code'] = 'DOCUMENT_EXTRACTION_PARTIAL'
                    incomplete = payload.get('incomplete')
                    if isinstance(incomplete, list):
                        safe_incomplete = []
                        for item in incomplete[:100]:
                            if not isinstance(item, dict):
                                continue
                            reason = item.get('reason')
                            if not isinstance(reason, str) or not re.fullmatch(
                                    r'[a-z][a-z0-9_]{0,63}', reason):
                                continue
                            detail = {'reason': reason}
                            page = item.get('page')
                            if type(page) is int and 1 <= page <= 100_000:
                                detail['page'] = page
                            safe_incomplete.append(detail)
                        report['incomplete'] = safe_incomplete
                        report['incomplete_count'] = (
                            payload.get('incomplete_count')
                            if type(payload.get('incomplete_count')) is int
                            and payload['incomplete_count'] >= len(safe_incomplete)
                            else len(safe_incomplete)
                        )
        return report

    def start(self, owner, operation, source_id, *, entry_override=None,
              since=None, limit=None, dry_run=False):
        if entry_override is None:
            entry, fingerprint, chat, topic = self.source(source_id)
        else:
            topic_source = telegram_export_source(source_id)
            if topic_source is None:
                raise Refused('UNSUPPORTED_SOURCE')
            entry = entry_override
            chat, topic_value = topic_source
            topic = telegram_scope_directory(topic_value)
            fingerprint = hashlib.sha256(
                json.dumps(entry, sort_keys=True, separators=(',', ':')).encode()
            ).hexdigest()
        if chat is None:
            return self.start_external(
                owner, operation, source_id, entry, fingerprint,
                since=since, limit=limit, dry_run=dry_run,
            )
        base_fingerprint = fingerprint
        revision = media_revision(self.root, chat, topic) if operation in {'ingest', 'embed'} else ''
        if operation == 'ingest' and revision:
            fingerprint = hashlib.sha256((fingerprint + revision).encode()).hexdigest()
        if operation == 'ingest' and dry_run:
            fingerprint = f'{fingerprint}:dry-run'
        ingest = None
        embed_job_id = None
        if operation == 'embed':
            ingest_fingerprint = (
                hashlib.sha256((base_fingerprint + revision).encode()).hexdigest()
                if revision else base_fingerprint
            )
            ingest = self.db.execute(
                "SELECT * FROM requests WHERE owner=? AND source=? AND fingerprint=? "
                "AND operation='ingest'",
                (owner, source_id, ingest_fingerprint),
            ).fetchone()
            if ingest is None or self.status(ingest)['status'] != 'done':
                raise Refused('INGEST_REQUIRED')
            # Bind this embed request to the completed ingest revision before
            # looking for an idempotent embed request. A later ingest therefore
            # cannot accidentally reuse an older embed job.
            embed_job_id = self.dispatch(ingest)['job_id']
            fingerprint = f'{base_fingerprint}:ingest:{ingest["id"]}'
        relevant = self.db.execute(
            """SELECT r.*, coalesce(e.base_fingerprint,r.fingerprint) AS source_fingerprint
               FROM requests r LEFT JOIN embed_renewals e ON e.request_id=r.id
               WHERE owner=? AND source=? AND operation=? ORDER BY r.created DESC""",
            (owner, source_id, operation),
        ).fetchall()
        for row in relevant:
            revision_matches = row['source_fingerprint'] == fingerprint
            if operation == 'embed' and not revision_matches:
                revision_matches = self._embed_row_matches_revision(row, fingerprint)
            if revision_matches:
                if operation == 'ingest':
                    bound_attempt = self.db.execute(
                        'SELECT 1 FROM attempts WHERE request_id=? AND attempt=?',
                        (row['id'], row['attempt']),
                    ).fetchone()
                    if row['state'] == 'cancelled' and bound_attempt is None:
                        # The worker may have recorded a cancellation tombstone
                        # for this idempotency key before a job was bound. Never
                        # redispatch that key; require an explicit new source
                        # revision/request instead.
                        raise Refused('INGEST_CANCELLED')
                    self.stage(source_id, entry, base_fingerprint, chat, topic, revision)
                elif self.status(row)['retryable']:
                    return self.handle(owner, 'retry', row['id'])
                return self.dispatch(row)
            if self.status(row)['status'] not in TERMINAL:
                raise Refused('SOURCE_BUSY')
        if operation == 'ingest':
            staged = self.stage(source_id, entry, base_fingerprint, chat, topic, revision)
            argv = ['telegram', 'ingest', '--job', str(staged), '--project', entry['project']]
            if dry_run:
                argv.append('--dry-run')
        else:
            if operation != 'embed' or ingest is None or embed_job_id is None:
                raise Refused('INGEST_REQUIRED')
            argv = ['embed', '--job', str(self.root / 'jobs' / embed_job_id / 'telegram-ingest'),
                    '--project', entry['project']]
        now = timestamp()
        request_id = str(uuid.uuid4())
        with self.db:
            self.db.execute('INSERT INTO requests(id,owner,source,fingerprint,operation,argv,created,updated) VALUES(?,?,?,?,?,?,?,?)',
                            (request_id, owner, source_id, fingerprint, operation, json.dumps(argv), now, now))
        return self.dispatch(self.row(owner, request_id))

    @staticmethod
    def _base_fingerprint(value):
        # New runs use "<base>:<nonce>" so the requests uniqueness constraint
        # still allows a fresh request while the source revision stays stable.
        return str(value).split(':', 1)[0]

    def start_external(self, owner, operation, source_id, entry, fingerprint, *,
                       since=None, limit=None, dry_run=False):
        # External sources: no staged files, the connector fetches from the API.
        provider, external_id = source_id.split(':', 1)
        fingerprint_variants = self._source_fingerprint_variants(source_id, entry)
        fingerprint_variants.add(fingerprint)
        if operation == 'ingest':
            if provider == 'gitlab':
                host, project_path = external_id.split('/', 1)
                argv = ['gitlab', 'ingest', '--host', host, '--project', project_path,
                        '--project-slug', entry['project']]
            else:
                argv = [provider, 'ingest', '--repo', external_id, '--project', entry['project']]
            if since is not None:
                argv.extend(['--since', since])
            if limit is not None:
                argv.extend(['--limit', str(limit)])
            if dry_run:
                argv.append('--dry-run')
        elif operation == 'embed':
            ingests = self.db.execute(
                'SELECT * FROM requests WHERE owner=? AND source=? AND operation=?'
                ' ORDER BY created DESC',
                (owner, source_id, 'ingest'),
            ).fetchall()
            ingest = next((row for row in ingests
                           if self._base_fingerprint(row['fingerprint']) in fingerprint_variants
                           and self._argv_project(json.loads(row['argv'])) == entry['project']
                           and '--dry-run' not in json.loads(row['argv'])), None)
            if ingest is None or self.status(ingest)['status'] != 'done':
                raise Refused('INGEST_REQUIRED')
            argv = ['external', 'embed', '--source', source_id, '--project', entry['project']]
        else:
            raise Refused('COMMAND_NOT_ALLOWED')
        relevant = self.db.execute(
            """SELECT r.*, coalesce(e.base_fingerprint,r.fingerprint) AS source_fingerprint
               FROM requests r LEFT JOIN embed_renewals e ON e.request_id=r.id
               WHERE owner=? AND source=? AND operation=? ORDER BY r.created DESC""",
            (owner, source_id, operation),
        ).fetchall()
        request_fingerprint = f'{fingerprint}:dry-run' if dry_run else f'{fingerprint}:real'
        matching_rows = []
        active_row = None
        for row in relevant:
            try:
                row_project = self._argv_project(json.loads(row['argv']))
            except (TypeError, json.JSONDecodeError):
                continue
            row_argv = json.loads(row['argv'])
            row_is_dry_run = isinstance(row_argv, list) and '--dry-run' in row_argv
            if (self._base_fingerprint(row['source_fingerprint']) in fingerprint_variants
                    and row_project == entry['project']
                    and row_is_dry_run == dry_run):
                matching_rows.append(row)
                if row['state'] not in TERMINAL:
                    current_status = self.status(row)
                    if current_status['status'] not in TERMINAL and active_row is None:
                        active_row = row
        if active_row is not None:
            if json.loads(active_row['argv']) != argv:
                raise Refused('SOURCE_BUSY')
            return self.dispatch(active_row)
        if matching_rows:
            # Deterministic next generation: concurrent callers race on the
            # requests uniqueness constraint instead of both creating a run.
            request_fingerprint = f"{request_fingerprint}:{len(matching_rows)}"
        now = timestamp()
        request_id = str(uuid.uuid4())
        try:
            with self.db:
                self.db.execute(
                    'INSERT INTO requests(id,owner,source,fingerprint,operation,argv,created,updated) VALUES(?,?,?,?,?,?,?,?)',
                    (request_id, owner, source_id, request_fingerprint, operation,
                     json.dumps(argv), now, now),
                )
        except sqlite3.IntegrityError:
            row = self.db.execute(
                'SELECT * FROM requests WHERE owner=? AND source=? AND fingerprint=? AND operation=?',
                (owner, source_id, request_fingerprint, operation),
            ).fetchone()
            if row is None:
                raise Refused('SOURCE_BUSY') from None
            if json.loads(row['argv']) != argv:
                raise Refused('SOURCE_BUSY') from None
            return self.dispatch(row)
        return self.dispatch(self.row(owner, request_id))

    @staticmethod
    def _argv_project(argv):
        if not isinstance(argv, list):
            return None
        if len(argv) >= 2 and argv[0] == 'gitlab' and argv[1] == 'ingest':
            flag = '--project-slug'
            try:
                index = argv.index(flag)
            except ValueError:
                return None
            return argv[index + 1] if index + 1 < len(argv) else None
        for flag in ('--project', '--project-slug'):
            try:
                index = argv.index(flag)
            except ValueError:
                continue
            if index + 1 < len(argv):
                return argv[index + 1]
        return None

    def external_source_status(self, owner, source_id, entry, command):
        if command != 'source-status':
            raise Refused('COMMAND_NOT_ALLOWED')
        if DOCUMENT_SOURCE_RE.fullmatch(source_id):
            db = self.worker_api(
                'document-source-overview', source_id=source_id, project=entry['project'],
            )
        else:
            db = self.worker_api('source-overview', source_id=source_id, project=entry['project'])
        rows = self.db.execute(
            'SELECT * FROM requests WHERE owner=? AND source=? ORDER BY created DESC',
            (owner, source_id),
        ).fetchall()
        by_operation = {}
        for row in rows:
            try:
                argv = json.loads(row['argv'])
            except (TypeError, json.JSONDecodeError):
                continue
            if self._argv_project(argv) != entry['project']:
                continue
            if row['operation'] not in by_operation:
                by_operation[row['operation']] = {
                    'request_id': row['id'], 'status': self.status(row)['status'],
                }
        if DOCUMENT_SOURCE_RE.fullmatch(source_id):
            return {**db, 'registered': True,
                    'embedding_job': by_operation.get('document_embed')}
        return {'source_id': source_id, 'provider': source_id.split(':', 1)[0],
                'counts': db, 'ingest': by_operation.get('ingest'),
                'embed': by_operation.get('embed')}

    def managed_ingest(self, owner, source_id, project, *, since=None, limit=None, dry_run=False):
        entry, fingerprint, _parsed = self._managed_source_entry(owner, source_id, project)
        is_telegram = telegram_export_source(source_id) is not None
        if since is not None:
            if (not isinstance(since, str) or len(since) > 40
                    or any(ord(char) < 32 or ord(char) == 127 for char in since)):
                raise Refused('INVALID_SINCE')
            try:
                if re.fullmatch(r'\d{4}-\d{2}-\d{2}', since):
                    datetime.date.fromisoformat(since)
                else:
                    parsed_since = datetime.datetime.fromisoformat(since.replace('Z', '+00:00'))
                    if parsed_since.tzinfo is None or parsed_since.utcoffset() is None:
                        raise ValueError
            except ValueError:
                raise Refused('INVALID_SINCE') from None
        if limit is not None and (type(limit) is not int or not 1 <= limit <= 100):
            raise Refused('INVALID_LIMIT')
        if is_telegram and (since is not None or limit is not None):
            raise Refused('TELEGRAM_EXPORT_IS_ALREADY_BOUNDED')
        if dry_run and since is None and not is_telegram:
            raise Refused('SINCE_REQUIRED_FOR_DRY_RUN')
        if not dry_run and since is None and not is_telegram:
            overview = self.worker_api('source-overview', source_id=source_id, project=project)
            if overview.get('threads', 0) == 0:
                raise Refused('SINCE_REQUIRED_FOR_INITIAL_IMPORT')
        if is_telegram:
            return self.start(
                owner, 'ingest', source_id, entry_override=entry, dry_run=dry_run,
            )
        return self.start_external(
            owner, 'ingest', source_id, entry, fingerprint,
            since=since, limit=limit, dry_run=dry_run,
        )

    def managed_embed(self, owner, source_id, project):
        entry, fingerprint, _parsed = self._managed_source_entry(owner, source_id, project)
        if telegram_export_source(source_id) is not None:
            return self.start(owner, 'embed', source_id, entry_override=entry)
        if DOCUMENT_SOURCE_RE.fullmatch(source_id):
            return self.start_document_embed(owner, source_id, project)
        return self.start_external(owner, 'embed', source_id, entry, fingerprint)

    def document_source_overview(self, owner, source_id, project):
        self._managed_source_entry(owner, source_id, project)
        try:
            result = self.worker_api(
                'document-source-overview', source_id=source_id, project=project,
            )
        except JobsError:
            raise Refused('DOCUMENT_SOURCE_UNAVAILABLE') from None
        if (not isinstance(result, dict) or result.get('source_id') != source_id
                or result.get('project') != project):
            raise Refused('DOCUMENT_SOURCE_UNAVAILABLE')
        return result

    def document_source_status(self, owner, source_id, project):
        """Show either a persisted document or safe import-request progress."""
        if not isinstance(source_id, str) or DOCUMENT_SOURCE_RE.fullmatch(source_id) is None:
            raise Refused('INVALID_SOURCE_ID')
        if not isinstance(project, str) or SLUG_RE.fullmatch(project) is None:
            raise Refused('INVALID_PROJECT')
        if not self._project_granted(owner, project):
            raise Refused('PROJECT_NOT_ALLOWED')
        registration = self.db.execute(
            'SELECT provider FROM managed_sources WHERE owner=? AND source=? AND project=?',
            (owner, source_id, project),
        ).fetchone()
        if registration is None or registration['provider'] != 'document':
            raise Refused('SOURCE_NOT_REGISTERED')
        try:
            result = self.worker_api(
                'document-source-overview', source_id=source_id, project=project,
            )
        except JobsError:
            result = None
        if (isinstance(result, dict) and result.get('source_id') == source_id
                and result.get('project') == project):
            return result
        rows = self.db.execute(
            "SELECT * FROM requests WHERE owner=? AND source=? AND operation='document_import' "
            'ORDER BY created DESC,id DESC LIMIT 50', (owner, source_id),
        ).fetchall()
        requests = []
        for row in rows:
            try:
                argv = json.loads(row['argv'])
            except (TypeError, json.JSONDecodeError):
                continue
            if not isinstance(argv, list) or len(argv) not in {8, 9}:
                continue
            if argv[:2] != ['document', 'import'] or argv[4:6] != ['--project', project]:
                continue
            status = self.status(row)
            binding = self.db.execute(
                'SELECT job_id FROM attempts WHERE request_id=? AND attempt=?',
                (row['id'], row['attempt']),
            ).fetchone()
            requests.append({
                'request_id': row['id'],
                'job_id': binding['job_id'] if binding else None,
                'attempt': int(row['attempt']),
                'status': status['status'],
                'error_code': status.get('error_code'),
                'updated_at': status.get('updated_at'),
            })
        if requests:
            return {
                'source_id': source_id,
                'project': project,
                'status': 'import_pending' if any(
                    item['status'] not in TERMINAL for item in requests
                ) else 'import_failed',
                'requests': requests,
            }
        raise Refused('DOCUMENT_SOURCE_UNAVAILABLE')

    def document_upload_authorize(self, owner, project, source_id):
        """Authorize the isolated transfer daemon for one document source scope."""
        if not isinstance(source_id, str) or DOCUMENT_SOURCE_RE.fullmatch(source_id) is None:
            raise Refused('INVALID_SOURCE_ID')
        if not isinstance(project, str) or SLUG_RE.fullmatch(project) is None:
            raise Refused('INVALID_PROJECT')
        if not self._project_granted(owner, project):
            raise Refused('PROJECT_NOT_ALLOWED')
        try:
            catalog = self.worker_api('project-catalog', mode='list')
        except JobsError:
            raise Refused('PROJECT_CATALOG_UNAVAILABLE') from None
        projects = catalog.get('projects') if isinstance(catalog, dict) else None
        if not isinstance(projects, list) or not any(
            isinstance(item, dict) and item.get('slug') == project for item in projects
        ):
            raise Refused('PROJECT_NOT_FOUND')
        if source_id in self.sources:
            raise Refused('DOCUMENT_SOURCE_ID_RESERVED')
        entries = self.db.execute(
            'SELECT provider FROM managed_sources WHERE owner=? AND source=? AND project=?',
            (owner, source_id, project),
        ).fetchall()
        if any(row['provider'] != 'document' for row in entries):
            raise Refused('SOURCE_CONFLICT')
        return {'authorized': True, 'project': project, 'source_id': source_id}

    def _document_upload(self, upload_id):
        try:
            upload = self.worker_api('document-upload-overview', upload_id=upload_id)
        except JobsError as exc:
            code = str(exc)
            if code in DOCUMENT_IMPORT_PUBLIC_CODES:
                raise Refused(code) from None
            raise Refused('DOCUMENT_UPLOAD_UNAVAILABLE') from None
        expected = {
            'upload_id', 'project', 'source_id', 'title', 'extension',
            'size_bytes', 'sha256', 'created_at', 'staged', 'version',
        }
        if (not isinstance(upload, dict) or set(upload) != expected
                or upload.get('upload_id') != upload_id or upload.get('staged') is not True
                or not isinstance(upload.get('created_at'), int)
                or not isinstance(upload.get('size_bytes'), int)
                or not isinstance(upload.get('sha256'), str)
                or re.fullmatch(r'[0-9a-f]{64}', upload['sha256']) is None
                or not isinstance(upload.get('project'), str)
                or SLUG_RE.fullmatch(upload['project']) is None
                or not isinstance(upload.get('source_id'), str)
                or DOCUMENT_SOURCE_RE.fullmatch(upload['source_id']) is None
                or not isinstance(upload.get('title'), str)
                or not isinstance(upload.get('extension'), str)):
            raise Refused('DOCUMENT_UPLOAD_INVALID')
        return upload

    @staticmethod
    def _document_import_fingerprint(upload, *, dry_run):
        payload = {
            'upload_id': upload['upload_id'],
            'project': upload['project'],
            'source_id': upload['source_id'],
            'title': upload['title'],
            'extension': upload['extension'],
            'size_bytes': upload['size_bytes'],
            'sha256': upload['sha256'],
            'dry_run': bool(dry_run),
        }
        return hashlib.sha256(json.dumps(
            payload, sort_keys=True, separators=(',', ':'), ensure_ascii=False,
        ).encode()).hexdigest()

    def _validate_document_import_request(self, owner, row, project):
        try:
            argv = json.loads(row['argv'])
        except (TypeError, json.JSONDecodeError):
            raise Refused('SOURCE_REVISION_CHANGED') from None
        if (not isinstance(argv, list) or len(argv) not in {8, 9}
                or argv[:2] != ['document', 'import']
                or argv[2] != '--upload-id'
                or argv[4:6] != ['--project', project]
                or argv[6] != '--source-id' or argv[7] != row['source']
                or (len(argv) == 9 and argv[8] != '--dry-run')):
            raise Refused('SOURCE_REVISION_CHANGED')
        upload = self._document_upload(argv[3])
        if (upload['project'] != project or upload['source_id'] != row['source']
                or self._document_import_fingerprint(
                    upload, dry_run=len(argv) == 9,
                ) != row['fingerprint']):
            raise Refused('SOURCE_REVISION_CHANGED')
        self.document_upload_authorize(owner, project, row['source'])
        return upload

    def start_document_import(self, owner, upload_id, *, dry_run=False):
        upload = self._document_upload(upload_id)
        project, source_id = upload['project'], upload['source_id']
        self.document_upload_authorize(owner, project, source_id)
        fingerprint = self._document_import_fingerprint(upload, dry_run=dry_run)
        argv = [
            'document', 'import', '--upload-id', upload_id,
            '--project', project, '--source-id', source_id,
        ]
        if dry_run:
            argv.append('--dry-run')

        self.db.execute('BEGIN IMMEDIATE')
        existing = None
        try:
            conflict = self.db.execute(
                'SELECT provider FROM managed_sources WHERE owner=? AND source=? AND project=?',
                (owner, source_id, project),
            ).fetchone()
            if conflict is not None and conflict['provider'] != 'document':
                raise Refused('SOURCE_CONFLICT')
            self.db.execute(
                'INSERT INTO managed_sources(owner,source,project,provider,metadata,added) '
                "VALUES(?,?,?,'document','{}',?) ON CONFLICT(owner,source,project) DO NOTHING",
                (owner, source_id, project, timestamp()),
            )
            existing = self.db.execute(
                "SELECT * FROM requests WHERE owner=? AND source=? AND operation='document_import' "
                'AND fingerprint=?', (owner, source_id, fingerprint),
            ).fetchone()
            if existing is None:
                request_id = str(uuid.uuid4())
                now = timestamp()
                self.db.execute(
                    'INSERT INTO requests(id,owner,source,fingerprint,operation,argv,created,updated) '
                    'VALUES(?,?,?,?,?,?,?,?)',
                    (request_id, owner, source_id, fingerprint, 'document_import',
                     json.dumps(argv), now, now),
                )
            self.db.commit()
        except BaseException:
            if self.db.in_transaction:
                self.db.rollback()
            raise
        if existing is None:
            row = self.row(owner, request_id)
            return {**self.dispatch(row), 'status': 'queued', 'project': project,
                    'source_id': source_id, 'upload_id': upload_id, 'dry_run': dry_run,
                    'idempotent': False}

        status = self.status(existing)
        binding = self.db.execute(
            'SELECT job_id FROM attempts WHERE request_id=? AND attempt=?',
            (existing['id'], existing['attempt']),
        ).fetchone()
        if status['status'] in ACTIVE:
            result = self.dispatch(existing)
        elif status.get('retryable'):
            result = self.handle(owner, 'retry', existing['id'])
            status = self.status(self.row(owner, existing['id']))
        else:
            result = {
                'request_id': existing['id'],
                'job_id': binding['job_id'] if binding else None,
                'attempt': existing['attempt'],
            }
        return {**result, 'status': status['status'], 'project': project,
                'source_id': source_id, 'upload_id': upload_id, 'dry_run': dry_run,
                'error_code': status.get('error_code'), 'idempotent': True}

    def _validate_document_embed_request(self, owner, row, project):
        try:
            argv = json.loads(row['argv'])
        except (TypeError, json.JSONDecodeError):
            raise Refused('SOURCE_REVISION_CHANGED') from None
        if (not isinstance(argv, list) or len(argv) != 12
                or argv[:2] != ['document', 'embed']
                or argv[2:4] != ['--source-id', row['source']]
                or argv[4:6] != ['--project', project]
                or argv[6] != '--version' or not re.fullmatch(r'[1-9][0-9]*', argv[7])
                or argv[8] != '--extraction-version'
                or not re.fullmatch(r'[1-9][0-9]*', argv[9])
                or argv[10] != '--extraction-id'
                or re.fullmatch(r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', argv[11]) is None):
            raise Refused('SOURCE_REVISION_CHANGED')
        details = self.document_source_overview(owner, row['source'], project)
        selected = next(
            (item for item in details['versions']
             if item.get('version') == int(argv[7])),
            None,
        )
        extraction = next((item for item in (selected or {}).get('extractions', [])
                           if item.get('extraction_version') == int(argv[9])
                           and item.get('extraction_id') == argv[11]), None)
        if selected is None or extraction is None:
            raise Refused('SOURCE_REVISION_CHANGED')
        return {**selected, **extraction}

    def start_document_embed(
        self, owner, source_id, project, version=None, extraction_version=None,
    ):
        details = self.document_source_overview(owner, source_id, project)
        versions = details.get('versions')
        if not isinstance(versions, list):
            raise Refused('DOCUMENT_SOURCE_UNAVAILABLE')
        if version is None:
            selected = next((item for item in versions if item.get('is_current') is True), None)
        else:
            selected = next((item for item in versions if item.get('version') == version), None)
        if selected is None:
            raise Refused('DOCUMENT_VERSION_NOT_FOUND')
        if extraction_version is None:
            extraction = next((item for item in selected.get('extractions', [])
                               if item.get('extraction_id') == selected.get('extraction_id')),
                              None)
            if extraction is None:
                extraction = next(iter(selected.get('extractions', [])), None)
        else:
            extraction = next((item for item in selected.get('extractions', [])
                               if item.get('extraction_version') == extraction_version), None)
        if extraction is None:
            raise Refused('DOCUMENT_EXTRACTION_NOT_FOUND')
        extraction_id = extraction.get('extraction_id')
        version_number = selected.get('version')
        if (not isinstance(extraction_id, str)
                or re.fullmatch(r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', extraction_id) is None
                or type(version_number) is not int or version_number < 1):
            raise Refused('DOCUMENT_EXTRACTION_UNAVAILABLE')
        argv = [
            'document', 'embed', '--source-id', source_id, '--project', project,
            '--version', str(version_number), '--extraction-version',
            str(extraction.get('extraction_version')), '--extraction-id', extraction_id,
        ]
        fingerprint = hashlib.sha256(json.dumps({
            'source_id': source_id,
            'project': project,
            'version': version_number,
            'extraction_version': extraction.get('extraction_version'),
            'extraction_id': extraction_id,
            'model': MODEL_KEY,
        }, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
        rows = self.db.execute(
            "SELECT * FROM requests WHERE owner=? AND source=? AND operation='document_embed' "
            "ORDER BY created DESC",
            (owner, source_id),
        ).fetchall()
        for row in rows:
            try:
                old_argv = json.loads(row['argv'])
            except (TypeError, json.JSONDecodeError):
                continue
            if self._argv_project(old_argv) != project:
                continue
            if row['fingerprint'] == fingerprint:
                status = self.status(row)
                binding = self.db.execute(
                    'SELECT job_id FROM attempts WHERE request_id=? AND attempt=?',
                    (row['id'], row['attempt']),
                ).fetchone()
                if status['status'] in ACTIVE:
                    if old_argv != argv:
                        raise Refused('SOURCE_BUSY')
                    return {
                        **self.dispatch(row), 'status': status['status'],
                        'project': project, 'source_id': source_id,
                        'version': version_number,
                        'extraction_version': extraction.get('extraction_version'),
                        'idempotent': True,
                    }
                if status.get('retryable'):
                    return self.handle(owner, 'retry', row['id'])
                return {
                    'request_id': row['id'],
                    'job_id': binding['job_id'] if binding else None,
                    'status': status['status'], 'project': project,
                    'source_id': source_id, 'version': version_number,
                    'extraction_version': extraction.get('extraction_version'),
                    'idempotent': True,
                }
            if self.status(row)['status'] not in TERMINAL:
                raise Refused('SOURCE_BUSY')
        request_id = str(uuid.uuid4())
        now = timestamp()
        with self.db:
            self.db.execute(
                'INSERT INTO requests(id,owner,source,fingerprint,operation,argv,created,updated) '
                'VALUES(?,?,?,?,?,?,?,?)',
                (request_id, owner, source_id, fingerprint, 'document_embed',
                 json.dumps(argv), now, now),
            )
        return {
            **self.dispatch(self.row(owner, request_id)), 'status': 'queued',
            'project': project, 'source_id': source_id,
            'version': version_number,
            'extraction_version': extraction.get('extraction_version'),
            'idempotent': False,
        }

    def managed_search(self, owner, source_id, project, query, limit_text=None,
                       *, document_filters=None):
        entry, _fingerprint, _parsed = self._managed_source_entry(owner, source_id, project)
        return self.source_search(
            owner, source_id, query, limit_text, entry_override=entry,
            document_filters=document_filters,
        )

    def project_search(self, owner, project, query, limit_text=None,
                       *, document_filters=None):
        if not isinstance(project, str) or SLUG_RE.fullmatch(project) is None:
            raise Refused('INVALID_PROJECT')
        if not self._project_granted(owner, project):
            raise Refused('PROJECT_NOT_ALLOWED')
        if not isinstance(query, str) or not query.strip() or len(query) > SEARCH_MAX_QUERY_CHARS:
            raise Refused('INVALID_QUERY')
        if any(ord(char) < 32 or ord(char) == 127 for char in query) or query.lstrip().startswith('-'):
            raise Refused('INVALID_QUERY')
        if limit_text is None:
            limit = 5
        elif isinstance(limit_text, str) and re.fullmatch(r'(?:[1-9][0-9]?|100)', limit_text):
            limit = int(limit_text)
        else:
            raise Refused('INVALID_LIMIT')
        if limit > SEARCH_MAX_LIMIT:
            raise Refused('INVALID_LIMIT')
        if document_filters is None:
            document_filters = {}
        _validate_document_search_filters(document_filters)
        nonce = str(uuid.uuid4())
        source_key = f'project:{project}'
        request_id = str(uuid.uuid4())
        fingerprint_payload = {
            'cache_version': SEARCH_CACHE_VERSION, 'project': project,
            'query': query.strip(), 'limit': limit, 'request': nonce,
        }
        if document_filters:
            fingerprint_payload['document_filters'] = document_filters
        fingerprint = hashlib.sha256(json.dumps(
            fingerprint_payload,
            sort_keys=True, ensure_ascii=False, separators=(',', ':'),
        ).encode()).hexdigest()
        argv = ['search', query.strip(), '--project', project, '--limit', str(limit)]
        if document_filters:
            argv.extend(('--source-kind', 'document'))
        argv.extend(_document_search_argv(document_filters))
        argv.append('--json')
        now = timestamp()
        with self.db:
            self.db.execute(
                'INSERT INTO requests(id,owner,source,fingerprint,operation,argv,created,updated) '
                'VALUES(?,?,?,?,?,?,?,?)',
                (request_id, owner, source_key, fingerprint, 'project-search',
                 json.dumps(argv), now, now),
            )
            self.db.execute(
                """INSERT INTO project_search_scope
                   (request_id,project,query_sha256,result_limit,request_fingerprint)
                   VALUES(?,?,?,?,?)""",
                (request_id, project, hashlib.sha256(query.strip().encode()).hexdigest(),
                 limit, fingerprint),
            )
        row = self.row(owner, request_id)
        dispatched = self.dispatch(row)
        job_id = dispatched['job_id']
        deadline = time.monotonic() + SEARCH_WAIT_SECONDS
        while True:
            state = self.worker_api('status', job_id=job_id).get('state')
            if state == 'done':
                result = self.worker_api('result', job_id=job_id)
                if not isinstance(result, dict) or not isinstance(result.get('results'), list):
                    raise Refused('SEARCH_RESULT_INVALID')
                mode, degraded = result.get('mode'), result.get('degraded')
                if mode not in {'hybrid', 'fts'} or type(degraded) is not bool:
                    raise Refused('SEARCH_RESULT_INVALID')
                results = []
                for item in result['results'][:limit]:
                    if not isinstance(item, dict):
                        raise Refused('SEARCH_RESULT_INVALID')
                    text = item.get('text') if isinstance(item.get('text'), str) else ''
                    row_data = {key: item.get(key) for key in (
                        'source_id', 'chat_id', 'chat_title', 'topic_id', 'topic_title',
                        'message_id', 'author', 'score', 'thread_ref', 'item_ref',
                        'item_kind', 'url', 'state', 'labels',
                    )}
                    row_data.update({
                        'date': item.get('posted_at'), 'text': text[:1200],
                        'text_truncated': len(text) > 1200,
                    })
                    if item.get('document_id') is not None:
                        row_data.update(_safe_document_result_fields(item))
                    results.append(row_data)
                self._require_request_project(owner, self.row(owner, request_id))
                with self.db:
                    self.db.execute(
                        "UPDATE requests SET state='done',counts=?,updated=? WHERE id=?",
                        (json.dumps({'result_count': len(results)}, sort_keys=True), timestamp(), request_id),
                    )
                return {'request_id': request_id, 'job_id': job_id, 'project': project,
                        'mode': mode, 'degraded': degraded,
                        'degraded_reason': result.get('degraded_reason'),
                        'result_count': len(results), 'results': results}
            if state in {'failed', 'timed_out', 'cancelled'}:
                with self.db:
                    self.db.execute(
                        'UPDATE requests SET state=?,error_code=?,updated=? WHERE id=?',
                        (state, 'SEARCH_FAILED', timestamp(), request_id),
                    )
                return {'request_id': request_id, 'job_id': job_id, 'project': project,
                        'status': state, 'error_code': 'SEARCH_FAILED'}
            if time.monotonic() >= deadline:
                return {'request_id': request_id, 'job_id': job_id, 'project': project,
                        'status': state or 'running', 'error_code': 'SEARCH_PENDING'}
            time.sleep(0.5)

    def _validate_project_search_retry(self, row, argv, project):
        if (not isinstance(project, str) or SLUG_RE.fullmatch(project) is None
                or row['source'] != f'project:{project}'
                or not isinstance(argv, list) or len(argv) < 7
                or argv[0] != 'search' or argv[2:5] != ['--project', project, '--limit']):
            raise Refused('SOURCE_REVISION_CHANGED')
        query = argv[1]
        limit_text = argv[5]
        if argv[-1] != '--json':
            raise Refused('SOURCE_REVISION_CHANGED')
        if argv[6] == '--json':
            if len(argv) != 7:
                raise Refused('SOURCE_REVISION_CHANGED')
            filter_tokens = []
        elif argv[6:8] == ['--source-kind', 'document']:
            filter_tokens = argv[8:-1]
        else:
            raise Refused('SOURCE_REVISION_CHANGED')
        try:
            _unused_limit, filters = _parse_search_tail(filter_tokens)
        except Refused:
            raise Refused('SOURCE_REVISION_CHANGED') from None
        if bool(filters) != (argv[6] == '--source-kind'):
            raise Refused('SOURCE_REVISION_CHANGED')
        if (not isinstance(query, str) or not query or query != query.strip()
                or len(query) > SEARCH_MAX_QUERY_CHARS
                or any(ord(char) < 32 or ord(char) == 127 for char in query)
                or query.lstrip().startswith('-') or not isinstance(limit_text, str)
                or re.fullmatch(r'(?:[1-9][0-9]?|50)', limit_text) is None):
            raise Refused('SOURCE_REVISION_CHANGED')
        scope = self.db.execute(
            'SELECT * FROM project_search_scope WHERE request_id=?', (row['id'],),
        ).fetchone()
        if (scope is None or scope['project'] != project
                or scope['query_sha256'] != hashlib.sha256(query.encode()).hexdigest()
                or scope['result_limit'] != int(limit_text)
                or scope['request_fingerprint'] != row['fingerprint']):
            raise Refused('SOURCE_REVISION_CHANGED')

    def source_search(self, owner, source_id, query, limit_text=None, *,
                      entry_override=None, document_filters=None):
        if entry_override is None:
            entry, _source_fingerprint, _chat, _topic = self.source(source_id)
        else:
            if (parse_source_id(source_id) is None
                    and telegram_export_source(source_id) is None
                    and DOCUMENT_SOURCE_RE.fullmatch(source_id) is None):
                raise Refused('UNSUPPORTED_SOURCE')
            entry = entry_override
        if (not isinstance(query, str) or not query.strip()
                or len(query) > SEARCH_MAX_QUERY_CHARS
                or any(ord(char) < 32 or ord(char) == 127 for char in query)
                or query.lstrip().startswith('-')):
            raise Refused('INVALID_QUERY')
        if limit_text is None:
            limit = 5
        elif (
            isinstance(limit_text, str)
            and re.fullmatch(r'(?:[1-9][0-9]?|100)', limit_text)
        ):
            limit = int(limit_text)
        else:
            raise Refused('INVALID_LIMIT')
        if limit > SEARCH_MAX_LIMIT:
            raise Refused('INVALID_LIMIT')
        if document_filters is None:
            document_filters = {}
        _validate_document_search_filters(document_filters)
        document_source = DOCUMENT_SOURCE_RE.fullmatch(source_id) is not None
        if document_filters and not document_source:
            raise Refused('INVALID_DOCUMENT_FILTER')
        try:
            if document_source:
                overview = self.worker_api(
                    'document-source-overview', source_id=source_id,
                    project=entry['project'],
                )
            else:
                overview = self.worker_api(
                    'source-overview', source_id=source_id, project=entry['project'],
                )
        except JobsError:
            raise Refused('WORKER_UNAVAILABLE') from None
        external = parse_source_id(source_id) is not None
        telegram_scope = telegram_export_source(source_id) if not external else None
        if external:
            if not overview.get('threads'):
                raise Refused('SOURCE_NOT_FOUND')
        elif document_source:
            if (not isinstance(overview, dict)
                    or not isinstance(overview.get('versions'), list)):
                raise Refused('SOURCE_NOT_FOUND')
            document_id = overview.get('document_id')
            try:
                valid_document_id = str(uuid.UUID(document_id)) == document_id
            except (ValueError, TypeError, AttributeError):
                valid_document_id = False
            if not valid_document_id:
                raise Refused('SOURCE_NOT_FOUND')
            if (document_filters.get('document_id') is not None
                    and document_filters['document_id'] != document_id):
                raise Refused('DOCUMENT_SCOPE_MISMATCH')
        elif not isinstance(overview.get('documents'), int) or overview['documents'] < 1:
            raise Refused('SOURCE_NOT_FOUND')
        normalized = query.strip()
        fingerprint = search_fingerprint(
            source_id, entry['project'], normalized, limit, document_filters,
        )
        matching = self.db.execute(
            "SELECT * FROM requests WHERE owner=? AND source=? AND operation='search' "
            "AND (fingerprint=? OR fingerprint LIKE ?) ORDER BY created DESC",
            (owner, source_id, fingerprint, f'{fingerprint}:%'),
        ).fetchall()
        row = None
        for candidate in matching:
            if candidate['state'] in TERMINAL:
                continue
            if self.status(candidate)['status'] not in TERMINAL:
                row = candidate
                break
        if row is None:
            generation = self.db.execute(
                "SELECT count(*) FROM requests WHERE owner=? AND source=? AND operation='search' "
                "AND (fingerprint=? OR fingerprint LIKE ?)",
                (owner, source_id, fingerprint, f'{fingerprint}:%'),
            ).fetchone()[0]
            request_fingerprint = fingerprint if generation == 0 else f'{fingerprint}:{generation}'
            argv = ['search', normalized, '--project', entry['project'], '--limit', str(limit),
                    '--source-kind', source_id.split(':', 1)[0] if external else
                    'document' if document_source else 'telegram',
                    '--source-id', source_id]
            argv.extend(_document_search_argv(document_filters))
            argv.append('--json')
            now = timestamp()
            request_id = str(uuid.uuid4())
            with self.db:
                self.db.execute(
                    'INSERT INTO requests(id,owner,source,fingerprint,operation,argv,created,updated) VALUES(?,?,?,?,?,?,?,?)',
                    (request_id, owner, source_id, request_fingerprint, 'search', json.dumps(argv), now, now),
                )
            row = self.row(owner, request_id)
        dispatched = self.dispatch(row)
        job_id = dispatched['job_id']
        deadline = time.monotonic() + SEARCH_WAIT_SECONDS
        while True:
            status = self.worker_api('status', job_id=job_id)
            state = status.get('state')
            if state == 'done':
                result = self.worker_api('result', job_id=job_id)
                if not isinstance(result, dict) or not isinstance(result.get('results'), list):
                    raise Refused('SEARCH_RESULT_INVALID')
                mode = result.get('mode')
                degraded = result.get('degraded')
                if mode not in {'hybrid', 'fts'} or type(degraded) is not bool:
                    raise Refused('SEARCH_RESULT_INVALID')
                rows = []
                for item in result['results'][:limit]:
                    item_source = item.get('source_id') if isinstance(item, dict) else None
                    source_matches = item_source == source_id
                    if (not source_matches and telegram_scope is not None
                            and telegram_scope[1] is None):
                        result_scope = telegram_export_source(item_source)
                        source_matches = result_scope is not None and result_scope[0] == telegram_scope[0]
                    if not isinstance(item, dict) or not source_matches:
                        raise Refused('SEARCH_RESULT_INVALID')
                    text = item.get('text')
                    if not isinstance(text, str):
                        text = ''
                    row_data = {
                        key: item.get(key) for key in (
                            'source_id', 'chat_id', 'chat_title', 'topic_id', 'topic_title',
                            'message_id', 'author', 'score',
                        )
                    }
                    if external:
                        for key in ('thread_ref', 'item_ref', 'item_kind', 'url',
                                    'state', 'labels'):
                            row_data[key] = item.get(key)
                    if document_source:
                        row_data.update(_safe_document_result_fields(item))
                    row_data['date'] = item.get('posted_at')
                    row_data['text'] = text[:1200]
                    row_data['text_truncated'] = len(text) > 1200
                    row_data['mode'] = mode
                    row_data['degraded'] = degraded
                    rows.append(row_data)
                if entry_override is not None:
                    self._managed_source_entry(owner, source_id, entry['project'])
                with self.db:
                    self.db.execute(
                        "UPDATE requests SET state='done',counts=?,updated=? WHERE id=?",
                        (json.dumps({'result_count': len(rows)}, sort_keys=True), timestamp(), row['id']),
                    )
                return {'request_id': row['id'], 'job_id': job_id,
                        'project': entry['project'], 'source_id': source_id,
                        'mode': mode, 'degraded': degraded,
                        'degraded_reason': result.get('degraded_reason'),
                        'result_count': len(rows), 'results': rows}
            if state in {'failed', 'timed_out', 'cancelled'}:
                with self.db:
                    self.db.execute(
                        'UPDATE requests SET state=?,error_code=?,updated=? WHERE id=?',
                        (state, 'SEARCH_FAILED', timestamp(), row['id']),
                    )
                return {'request_id': row['id'], 'job_id': job_id,
                        'project': entry['project'], 'source_id': source_id, 'status': state,
                        'error_code': 'SEARCH_FAILED'}
            if time.monotonic() >= deadline:
                return {'request_id': row['id'], 'job_id': job_id,
                        'project': entry['project'], 'source_id': source_id,
                        'status': state or 'running',
                        'error_code': 'SEARCH_PENDING'}
            time.sleep(0.5)

    def search_result(self, owner, request_id):
        row = self.row(owner, identifier(request_id))
        if row['operation'] not in {'search', 'project-search'}:
            raise Refused('SEARCH_REQUEST_NOT_FOUND')
        project = self._require_request_project(owner, row)
        if row['operation'] == 'search' and not self._retry_source_candidates(
                owner, row['source'], project):
            raise Refused('SOURCE_NOT_REGISTERED')
        attempt = self.db.execute(
            'SELECT job_id FROM attempts WHERE request_id=? AND attempt=?',
            (row['id'], row['attempt']),
        ).fetchone()
        if attempt is None:
            current = self.status(row)['status']
            if current == 'cancelled':
                return {'request_id': row['id'], 'job_id': None, 'status': 'cancelled',
                        'error_code': None}
            return {'request_id': row['id'], 'job_id': None, 'status': 'submitting',
                    'error_code': 'SEARCH_PENDING'}

        job_id = attempt['job_id']
        try:
            status = self.worker_api('status', job_id=job_id)
        except JobsError:
            raise Refused('WORKER_UNAVAILABLE') from None
        state = status.get('state') if isinstance(status, dict) else None
        if state not in TERMINAL | ACTIVE:
            raise Refused('SEARCH_STATUS_INVALID')
        if state != 'done':
            if state in TERMINAL:
                with self.db:
                    self.db.execute(
                        'UPDATE requests SET state=?,error_code=?,updated=? WHERE id=? AND owner=?',
                        (state, 'SEARCH_FAILED', timestamp(), row['id'], owner),
                    )
                return {'request_id': row['id'], 'job_id': job_id, 'project': project,
                        'status': state, 'error_code': 'SEARCH_FAILED'}
            return {'request_id': row['id'], 'job_id': job_id, 'project': project,
                    'status': state, 'error_code': 'SEARCH_PENDING'}

        try:
            result = self.worker_api('result', job_id=job_id)
        except JobsError:
            raise Refused('WORKER_UNAVAILABLE') from None
        if (not isinstance(result, dict) or not isinstance(result.get('results'), list)
                or result.get('mode') not in {'hybrid', 'fts'}
                or type(result.get('degraded')) is not bool):
            raise Refused('SEARCH_RESULT_INVALID')
        argv = json.loads(row['argv'])
        if not isinstance(argv, list):
            raise Refused('SEARCH_RESULT_INVALID')
        limit = 5
        try:
            limit_index = argv.index('--limit')
        except ValueError:
            limit_index = None
        if limit_index is not None:
            try:
                limit = int(argv[limit_index + 1])
            except (IndexError, TypeError, ValueError):
                raise Refused('SEARCH_RESULT_INVALID') from None
        if not 1 <= limit <= SEARCH_MAX_LIMIT:
            raise Refused('SEARCH_RESULT_INVALID')
        expected_source = row['source'] if row['operation'] == 'search' else None
        expected_scope = telegram_export_source(expected_source) if expected_source else None
        safe_results = []
        for item in result['results'][:limit]:
            if not isinstance(item, dict):
                raise Refused('SEARCH_RESULT_INVALID')
            if expected_source is not None:
                item_source = item.get('source_id')
                source_matches = item_source == expected_source
                if not source_matches and expected_scope is not None and expected_scope[1] is None:
                    result_scope = telegram_export_source(item_source)
                    source_matches = result_scope is not None and result_scope[0] == expected_scope[0]
                if not source_matches:
                    raise Refused('SEARCH_RESULT_INVALID')
            safe_item = {key: item.get(key) for key in (
                'source_id', 'chat_id', 'chat_title', 'topic_id', 'topic_title',
                'message_id', 'author', 'score', 'thread_ref', 'item_ref',
                'item_kind', 'url', 'state', 'labels',
            )}
            if item.get('document_id') is not None:
                safe_item.update(_safe_document_result_fields(item))
            text_value = item.get('text') if isinstance(item.get('text'), str) else ''
            safe_item.update({
                'date': item.get('posted_at'), 'text': text_value[:1200],
                'text_truncated': len(text_value) > 1200,
            })
            safe_results.append(safe_item)
        degraded_reason = result.get('degraded_reason')
        if degraded_reason not in {
            None, 'quota', 'worker_unavailable', 'worker_busy', 'timeout',
            'provider_unavailable',
        }:
            degraded_reason = None
        with self.db:
            self.db.execute(
                "UPDATE requests SET state='done',counts=?,error_code=NULL,updated=? "
                'WHERE id=? AND owner=?',
                (json.dumps({'result_count': len(safe_results)}, sort_keys=True),
                 timestamp(), row['id'], owner),
            )
        response = {
            'request_id': row['id'], 'job_id': job_id, 'status': 'done',
            'project': project,
            'mode': result['mode'], 'degraded': result['degraded'],
            'degraded_reason': degraded_reason, 'result_count': len(safe_results),
            'results': safe_results,
        }
        if row['operation'] == 'search':
            response['source_id'] = row['source']
        return response

    def renew_embed(self, owner, request_id):
        previous = self.row(owner, request_id)
        if previous['operation'] != 'embed':
            raise Refused('RENEW_EMBED_NOT_ALLOWED')
        self._require_request_project(owner, previous)
        prior_renewal = self.db.execute(
            'SELECT * FROM embed_renewals WHERE previous_request_id=?', (request_id,),
        ).fetchone()
        if prior_renewal is not None:
            return self.renewal_result(owner, prior_renewal)
        status = self.status(previous)
        if (status['status'] != 'failed' or status['attempts_remaining'] != 0
                or status['error_code'] not in RETRYABLE_ERRORS):
            raise Refused('RENEW_EMBED_NOT_ALLOWED')
        old_base = self.db.execute(
            'SELECT base_fingerprint FROM embed_renewals WHERE request_id=?', (request_id,),
        ).fetchone()
        expected_fingerprint = (
            old_base[0] if old_base else self._base_fingerprint(previous['fingerprint'])
        )
        _entry, fingerprint, _chat, _topic = self._embed_source_for_request(
            owner, previous, expected_fingerprint,
        )
        for row in self.db.execute(
            "SELECT * FROM requests WHERE owner=? AND source=? AND operation='embed' AND id<>?",
            (owner, previous['source'], request_id),
        ).fetchall():
            if self.status(row)['status'] not in TERMINAL:
                raise Refused('SOURCE_BUSY')
        previous_job = self.db.execute(
            'SELECT job_id FROM attempts WHERE request_id=? AND attempt=?',
            (request_id, previous['attempt']),
        ).fetchone()
        if previous_job is None:
            raise Refused('RENEW_EMBED_NOT_ALLOWED')
        previous_job = previous_job[0]
        new_id = str(uuid.uuid4())
        new_fingerprint = hashlib.sha256(f"{fingerprint}:renew:{request_id}".encode()).hexdigest()
        now = timestamp()
        with self.db:
            self.db.execute(
                'INSERT INTO requests(id,owner,source,fingerprint,operation,argv,created,updated) VALUES(?,?,?,?,?,?,?,?)',
                (new_id, owner, previous['source'], new_fingerprint, 'embed', previous['argv'], now, now),
            )
            self.db.execute(
                'INSERT INTO embed_renewals VALUES(?,?,?,?,?,?,?)',
                (request_id, new_id, previous_job, fingerprint, status['error_code'],
                 status['completed_batches'], now),
            )
        return self.renewal_result(owner, self.db.execute(
            'SELECT * FROM embed_renewals WHERE previous_request_id=?', (request_id,),
        ).fetchone())

    def renewal_result(self, owner, link):
        previous = self.row(owner, link['previous_request_id'])
        row = self.row(owner, link['request_id'])
        if (previous['operation'] != 'embed' or row['operation'] != 'embed'
                or row['source'] != previous['source'] or row['argv'] != previous['argv']):
            raise Refused('RENEWAL_SCOPE_INVALID')
        self._embed_source_for_request(owner, previous, link['base_fingerprint'])
        self._embed_source_for_request(owner, row, link['base_fingerprint'])
        return {
            **self.dispatch(row),
            'source_id': row['source'],
            'previous_request_id': link['previous_request_id'],
            'previous_job_id': link['previous_job_id'],
            'renewal_reason': link['reason'],
            'completed_batches': link['completed_batches'],
        }

    def job_list(self, owner, filters):
        selection = {}
        for token in filters:
            key, sep, value = token.partition('=')
            if not sep or key not in {'source_id', 'status', 'owner'} or key in selection:
                raise Refused('INVALID_FILTER')
            selection[key] = value
        if selection.get('owner', owner) != owner:
            raise Refused('OWNER_NOT_ALLOWED')
        if 'source_id' in selection:
            if selection['source_id'] not in self.sources:
                registered = self.db.execute(
                    'SELECT 1 FROM managed_sources WHERE owner=? AND source=? LIMIT 1',
                    (owner, selection['source_id']),
                ).fetchone()
                if registered is None:
                    raise Refused('SOURCE_NOT_ALLOWED')
        if 'status' in selection and selection['status'] not in TERMINAL | ACTIVE:
            raise Refused('INVALID_STATUS')
        rows = self.db.execute(
            'SELECT * FROM requests WHERE owner=? AND (? IS NULL OR source=?) ORDER BY created DESC',
            (owner, selection.get('source_id'), selection.get('source_id')),
        )
        results = []
        for row in rows:
            try:
                self._require_request_project(owner, row)
            except Refused:
                continue
            status = self.status(row)
            if selection.get('status', status['status']) == status['status']:
                results.append({'request_id': row['id'], 'source_id': row['source'],
                                'owner': owner, 'operation': row['operation'], **status})
            if len(results) == 25:
                break
        return {'jobs': results}

    def job_logs(self, row, limit):
        per_attempt = self.db.execute(
            'SELECT attempt,job_id FROM attempts WHERE request_id=? ORDER BY attempt DESC', (row['id'],),
        ).fetchall()
        logs = []
        for attempt in per_attempt:
            result = self.worker_api('job-log', job_id=attempt['job_id'], limit=limit)
            logs.extend({**event, 'attempt': attempt['attempt']} for event in result['events'])
        return {'request_id': row['id'], 'events': sorted(logs, key=lambda event: event['at'], reverse=True)[:limit]}

    def health(self, providers_only=False):
        try:
            return self.worker_api('provider-overview' if providers_only else 'queue-overview')
        except JobsError:
            return {'worker': 'unavailable'}

    def inspect_source(self, owner, source_id, command, project=None):
        if project is None:
            entry, _, chat, topic = self.source(source_id)
        else:
            entry, _fingerprint, parsed = self._managed_source_entry(owner, source_id, project)
            if parse_source_id(source_id) is not None:
                return self.external_source_status(owner, source_id, entry, command)
            chat, topic_value = parsed
            topic = telegram_scope_directory(topic_value)
        if chat is None:
            return self.external_source_status(owner, source_id, entry, command)
        with contextlib.ExitStack() as stack:
            fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            stack.callback(os.close, fd)
            source = stack.enter_context(descend(fd, ['imports', chat, topic]))
            manifest_bytes = read_input(source, 'manifest.json', 4 * 1024**2)
            manifest = json.loads(manifest_bytes)
            hashes = {'manifest.json': hashlib.sha256(manifest_bytes).hexdigest()}
            message_size, hashes['messages.jsonl'] = _hash_input(
                source, 'messages.jsonl', CONTROL_FILE_MAX_BYTES,
            )
            service_size, hashes['services.jsonl'] = _hash_input(
                source, 'services.jsonl', CONTROL_FILE_MAX_BYTES,
            )
            _services_manifest_size, services_manifest_sha = _hash_input(
                source, 'services_manifest.json', SERVICES_MANIFEST_MAX_BYTES,
            )
            try:
                services_manifest = json.loads(read_input(
                    source, 'services_manifest.json', SERVICES_MANIFEST_MAX_BYTES,
                ))
            except (OSError, ValueError, UnicodeError):
                raise Refused('SERVICES_MANIFEST_INVALID') from None
            if hashes != entry['hashes']:
                raise Refused('HASH_MISMATCH')
            if (not isinstance(services_manifest, dict)
                    or services_manifest.get('source_id') != source_id
                    or services_manifest.get('services_sha256') != hashes['services.jsonl']
                    or type(services_manifest.get('event_count')) is not int
                    or services_manifest['event_count'] < 0):
                raise Refused('SERVICES_MANIFEST_INVALID')
            manifest_limit = _manifest_media_limit(manifest_bytes)
            downloaded_count = 0
            with open_input(source, 'messages.jsonl') as stream:
                for rel, size, digest in media_items(stream, manifest_limit):
                    downloaded_count += 1
                    if command == 'reindex':
                        with descend(source, rel[:-1]) as parent:
                            with open_input(parent, rel[-1]) as media_stream:
                                if (os.fstat(media_stream.fileno()).st_size != size
                                        or hashlib.file_digest(media_stream, 'sha256').hexdigest() != digest):
                                    raise Refused('DATA_MISMATCH')
            recovered = {}
            resume_hash = None
            try:
                resume = stack.enter_context(descend(source, ['media-resume']))
            except FileNotFoundError:
                resume = None
            if resume is not None:
                resume_hashes = dict(hashes)
                resume_hashes['services_manifest.json'] = services_manifest_sha
                try:
                    checkpoint = read_input(resume, 'status.json', 4 * 1024**2)
                except OSError:
                    raise Refused('MEDIA_CHECKPOINT_INVALID') from None
                resume_hash = hashlib.sha256(checkpoint).hexdigest()
                try:
                    recovered = resumed_photos(
                        checkpoint, resume_hashes, _iter_jsonl_input(source, 'messages.jsonl'),
                    )
                except LoadError:
                    raise Refused('MEDIA_CHECKPOINT_MISMATCH') from None
            missing_count = 0
            missing_ids = []
            over_limit_count = 0
            over_limit_ids = []
            over_100_mib_count = 0
            over_100_mib_ids = []
            message_count = 0
            for row in _iter_jsonl_input(source, 'messages.jsonl'):
                message_count += 1
                if message_count > manifest.get('message_count', 0):
                    raise Refused('DATA_MISMATCH')
                media = row.get('media')
                if media is None:
                    continue
                if not isinstance(media, dict):
                    raise Refused('DATA_MISMATCH')
                mid = row['message_id']
                if media.get('reason') in {'over_100_MiB', 'over_limit'}:
                    over_limit_count += 1
                    if len(over_limit_ids) < 1000:
                        over_limit_ids.append(mid)
                if media.get('reason') == 'over_100_MiB':
                    over_100_mib_count += 1
                    if len(over_100_mib_ids) < 1000:
                        over_100_mib_ids.append(mid)
                if mid not in recovered and media.get('path') is None:
                    missing_count += 1
                    if len(missing_ids) < 1000:
                        missing_ids.append(mid)
            if message_count != manifest.get('message_count'):
                raise Refused('DATA_MISMATCH')
            if command == 'reindex' and resume is not None:
                for receipt in recovered.values():
                    try:
                        rel = parts(receipt['path'])
                    except Refused:
                        raise Refused('MEDIA_CHECKPOINT_MISMATCH') from None
                    if (len(rel) != 3 or rel[0] not in {'media', 'media-resume'}):
                        raise Refused('MEDIA_CHECKPOINT_MISMATCH')
                    media_root = source if rel[0] == 'media' else resume
                    media_dirs = rel[:-1] if rel[0] == 'media' else rel[1:-1]
                    try:
                        with descend(media_root, media_dirs) as parent:
                            size, digest = _hash_input(parent, rel[-1], receipt['size'])
                    except OSError:
                        raise Refused('DATA_MISMATCH') from None
                    if size != receipt['size'] or digest != receipt['sha256']:
                        raise Refused('DATA_MISMATCH')
            service_count = sum(1 for _ in _iter_jsonl_input(source, 'services.jsonl'))
        media = {'total': downloaded_count + len(recovered) + missing_count,
                 'recovered': len(recovered), 'missing': missing_count,
                 'over_100_MiB': over_100_mib_count, 'over_limit': over_limit_count,
                 'missing_message_ids': missing_ids,
                 'over_100_MiB_message_ids': over_100_mib_ids,
                 'over_limit_message_ids': over_limit_ids,
                 'message_ids_truncated': max(missing_count, over_limit_count) > 1000}
        if command == 'media-status':
            return {'source_id': source_id, **media}
        db = self.worker_api('source-overview', source_id=source_id, project=entry['project'])
        rows = self.db.execute(
            'SELECT * FROM requests WHERE owner=? AND source=? ORDER BY created DESC',
            (owner, source_id),
        ).fetchall()
        by_operation = {}
        for row in rows:
            try:
                saved_argv = json.loads(row['argv'])
            except (TypeError, json.JSONDecodeError):
                continue
            if self._argv_project(saved_argv) != entry['project']:
                continue
            if row['operation'] not in by_operation:
                by_operation[row['operation']] = {
                    'request_id': row['id'], 'status': self.status(row)['status'],
                }
        export = {'complete': manifest.get('complete') is True,
                  'messages': message_count,
                  'service_events': service_count,
                  'sha256': {**hashes, 'services_manifest.json': services_manifest_sha}}
        result = {'source_id': source_id, 'export': export, 'media': media,
                  'staging': {'checked': True, 'media_resume_sha256': resume_hash},
                  'ingest': by_operation.get('ingest'), 'embed': by_operation.get('embed'),
                  'counts': db, 'media_missing': missing_count}
        if command == 'reindex':
            result['integrity'] = {
                'media_sha256_verified': downloaded_count + len(recovered),
                'messages_match': export['messages'] == db['messages'] == db['unique_messages'],
                'service_events_match': export['service_events'] == db['service_events'],
                'ingested_media_match': db['messages_with_media'] == downloaded_count + len(recovered),
            }
        return result

    def audit_start(self, owner, command):
        with self.db:
            return self.db.execute(
                'INSERT INTO audit_log(at,owner,command,result) VALUES(?,?,?,?)',
                (timestamp(), owner, command if command in COMMANDS else 'invalid', 'STARTED'),
            ).lastrowid

    def audit(self, owner, command, args, response, *, seq=None):
        candidates = [token.removeprefix('source_id=') for token in args]
        source_id = next((value for value in candidates
                          if value in self.sources or parse_source_id(value) is not None), None)
        request_id = response.get('request_id')
        job_id = response.get('job_id')
        if not request_id and command in {'job-status', 'job-logs', 'retry', 'cancel'} and args:
            row = self.db.execute('SELECT id,source,attempt FROM requests WHERE id=? AND owner=?',
                                  (args[0], owner)).fetchone()
            if row:
                request_id, source_id = row['id'], row['source']
                bound = self.db.execute('SELECT job_id FROM attempts WHERE request_id=? AND attempt=?',
                                        (request_id, row['attempt'])).fetchone()
                job_id = bound[0] if bound else None
        if request_id and source_id is None:
            row = self.db.execute('SELECT source FROM requests WHERE id=? AND owner=?',
                                  (request_id, owner)).fetchone()
            source_id = row[0] if row else None
        if response.get('ok'):
            outcome = 'OK'
        else:
            outcome = response['error_code']
        if seq is None:
            seq = self.audit_start(owner, command)
        with self.db:
            self.db.execute(
                'UPDATE audit_log SET source=?,request_id=?,job_id=?,result=? WHERE seq=? AND owner=?',
                (source_id, request_id, job_id, outcome, seq, owner),
            )

    def handle(self, owner, command, *args):
        if command == 'capabilities' and not args:
            return self.capabilities()
        if command == 'project-list' and not args:
            return self.project_list(owner)
        if command == 'project-create' and len(args) == 2:
            return self.project_create(owner, args[0], args[1])
        if command == 'source-list' and len(args) <= 1:
            return self.source_list(owner, args[0] if args else None)
        if command == 'source-add' and len(args) == 2:
            return self.source_add(owner, args[0], args[1])
        if command == 'source-status' and len(args) == 2:
            if DOCUMENT_SOURCE_RE.fullmatch(args[0]) is not None:
                return self.document_source_status(owner, args[0], args[1])
            entry, _fingerprint, parsed = self._managed_source_entry(owner, args[0], args[1])
            if parsed == 'document':
                return self.document_source_overview(owner, args[0], args[1])
            if parsed is None:
                return self.external_source_status(owner, args[0], entry, command)
            return self.inspect_source(owner, args[0], command, args[1])
        if command == 'ingest' and len(args) in {2, 3}:
            return self.managed_ingest(owner, args[0], args[1], since=args[2] if len(args) == 3 else None)
        if command == 'ingest-dry-run' and len(args) in {2, 3, 4}:
            limit = None
            since = args[2] if len(args) >= 3 else None
            if len(args) == 4:
                if not re.fullmatch(r'(?:[1-9][0-9]?|100)', args[3]):
                    raise Refused('INVALID_LIMIT')
                limit = int(args[3])
            return self.managed_ingest(owner, args[0], args[1], since=since,
                                       limit=limit, dry_run=True)
        if command == 'embed' and len(args) == 2:
            return self.managed_embed(owner, args[0], args[1])
        if command == 'document-embed' and len(args) in {2, 3, 4}:
            version = None
            extraction_version = None
            if len(args) >= 3 and args[2] != 'current':
                if not re.fullmatch(r'[1-9][0-9]{0,8}', args[2]):
                    raise Refused('INVALID_DOCUMENT_VERSION')
                version = int(args[2])
            if len(args) == 4:
                if version is None:
                    raise Refused('DOCUMENT_VERSION_REQUIRED_FOR_EXTRACTION')
                if not re.fullmatch(r'[1-9][0-9]{0,8}', args[3]):
                    raise Refused('INVALID_DOCUMENT_EXTRACTION_VERSION')
                extraction_version = int(args[3])
            return self.start_document_embed(
                owner, args[0], args[1], version, extraction_version,
            )
        if command == 'document-upload-authorize' and len(args) == 2:
            return self.document_upload_authorize(owner, args[0], args[1])
        if command == 'document-import' and len(args) == 1:
            if re.fullmatch(r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', args[0]) is None:
                raise Refused('INVALID_UPLOAD_ID')
            return self.start_document_import(owner, args[0])
        if command == 'document-import-dry-run' and len(args) == 1:
            if re.fullmatch(r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', args[0]) is None:
                raise Refused('INVALID_UPLOAD_ID')
            return self.start_document_import(owner, args[0], dry_run=True)
        if command == 'search-source' and len(args) >= 3:
            limit_text, document_filters = _parse_search_tail(args[3:])
            return self.managed_search(
                owner, args[0], args[1], args[2], limit_text,
                document_filters=document_filters,
            )
        if command == 'search-project' and len(args) >= 2:
            limit_text, document_filters = _parse_search_tail(args[2:])
            return self.project_search(
                owner, args[0], args[1], limit_text,
                document_filters=document_filters,
            )
        if command == 'job-status' and len(args) == 1:
            return self.safe_job_status(owner, args[0])
        if command == 'search-result' and len(args) == 1:
            return self.search_result(owner, args[0])
        if command == 'job-list' and len(args) <= 3:
            return self.job_list(owner, args)
        if command == 'provider-health' and args == ('--probe',):
            return {'probe': self.worker_api('provider-probe')}
        if command in {'queue-health', 'provider-health'} and not args:
            return self.health(providers_only=command == 'provider-health')
        if command == 'audit-log' and not args:
            return {'events': [dict(row) for row in self.db.execute(
                """SELECT a.at,a.owner,a.command,a.source AS source_id,a.request_id,a.job_id,a.result,
                          e.previous_request_id,e.previous_job_id,e.reason AS renewal_reason
                   FROM audit_log a LEFT JOIN embed_renewals e ON e.request_id=a.request_id
                   WHERE a.owner=? ORDER BY a.seq DESC LIMIT 25""", (owner,),
            )]}
        if command == 'job-logs' and len(args) in {1, 2}:
            n = args[1] if len(args) == 2 else '20'
            if not re.fullmatch(r'[1-9][0-9]?', n) or int(n) > 50:
                raise Refused('INVALID_LIMIT')
            row = self.row(owner, identifier(args[0]))
            self._require_request_project(owner, row)
            return self.job_logs(row, int(n))
        if command == 'search' and len(args) in {2, 3}:
            return self.source_search(owner, args[0], args[1], args[2] if len(args) == 3 else None)
        if command == 'asr' and len(args) == 1:
            return self.source_asr(owner, args[0])
        if command == 'asr' and len(args) == 2:
            return self.source_asr(owner, args[0], args[1], mode='full')
        if command == 'asr-pilot' and len(args) in {2, 3}:
            limit = args[2] if len(args) == 3 else '9'
            if not re.fullmatch(r'(?:[1-9]|[1-4][0-9]|50)', limit):
                raise Refused('INVALID_LIMIT')
            return self.source_asr(
                owner, args[0], args[1], mode='pilot', pilot_limit=int(limit),
            )
        if command == 'asr-status' and len(args) in {1, 2}:
            return self.source_asr_status(owner, args[0], args[1] if len(args) == 2 else None)
        if command == 'embed-asr' and len(args) in {1, 2}:
            return self.source_embed_asr(owner, args[0], args[1] if len(args) == 2 else None)
        if command in {'source-status', 'media-status', 'reindex'} and len(args) == 2:
            return self.inspect_source(owner, args[0], command, args[1])
        if len(args) != 1:
            raise Refused('INVALID_REQUEST')
        value = args[0]
        if command in {'source-status', 'media-status', 'reindex'}:
            return self.inspect_source(owner, value, command)
        if command in ('ingest', 'embed'):
            return self.start(owner, command, value)
        if command == 'renew-embed':
            return self.renew_embed(owner, identifier(value))
        if command not in ('retry', 'cancel'):
            raise Refused('COMMAND_NOT_ALLOWED')
        row = self.row(owner, identifier(value))
        self._require_request_project(owner, row)
        if command in {'retry', 'cancel'} and row['operation'] in ASR_STATIC_OPERATIONS:
            self._require_static_asr_enabled(row)
        status = self.status(row)
        row = self.db.execute('SELECT * FROM requests WHERE id=?', (row['id'],)).fetchone()
        if row is None:
            raise Refused('REQUEST_NOT_FOUND')
        if status.get('attempt') != row['attempt']:
            status = self.status(row)
            row = self.db.execute(
                'SELECT * FROM requests WHERE id=?', (row['id'],),
            ).fetchone()
            if row is None or status.get('attempt') != row['attempt']:
                raise Refused('CANCEL_UNCONFIRMED' if command == 'cancel'
                              else 'REQUEST_STATE_CHANGED')
        self._require_request_project(owner, row)
        if row['operation'] in ASR_STATIC_OPERATIONS:
            self._require_static_asr_enabled(row)
        if command == 'cancel':
            attempt = self.db.execute(
                'SELECT job_id FROM attempts WHERE request_id=? AND attempt=?',
                (row['id'], row['attempt']),
            ).fetchone()
            if row['state'] == 'cancelled' and attempt is None:
                return {'request_id': row['id'], 'job_id': None, 'status': 'cancelled',
                        'cancel_requested': False}
            if (status['status'] not in {'queued', 'running', 'waiting_quota', 'waiting_retry'}
                    and not (attempt is None and row['state'] in {
                        'queued', 'submitting', 'cancel_pending',
                    })):
                raise Refused('CANCEL_NOT_ALLOWED')
            if attempt is None:
                # Publish the cancellation intent before asking the worker to
                # install/confirm its idempotency tombstone. dispatch() checks
                # this state under the same SQLite write lock, so an uncertain
                # RPC result can never free the slot and later be resubmitted.
                self.db.execute('BEGIN IMMEDIATE')
                try:
                    current = self.db.execute(
                        'SELECT * FROM requests WHERE id=? AND owner=?',
                        (row['id'], owner),
                    ).fetchone()
                    bound = self.db.execute(
                        'SELECT job_id FROM attempts WHERE request_id=? AND attempt=?',
                        (row['id'], row['attempt']),
                    ).fetchone()
                    if current is None:
                        raise Refused('REQUEST_NOT_FOUND')
                    if bound is not None:
                        self.db.rollback()
                        row = current
                        attempt = bound
                    elif current['attempt'] != row['attempt']:
                        raise Refused('CANCEL_UNCONFIRMED')
                    elif current['state'] == 'cancelled':
                        self.db.rollback()
                        return {'request_id': row['id'], 'job_id': None,
                                'status': 'cancelled', 'cancel_requested': False}
                    elif current['state'] not in {'queued', 'submitting', 'cancel_pending'}:
                        raise Refused('CANCEL_NOT_ALLOWED')
                    else:
                        self.db.execute(
                            "UPDATE requests SET state='cancel_pending',updated=? "
                            'WHERE id=? AND owner=? AND attempt=?',
                            (timestamp(), row['id'], owner, row['attempt']),
                        )
                        self.db.commit()
                except BaseException:
                    if self.db.in_transaction:
                        self.db.rollback()
                    raise
            if attempt is None:
                try:
                    cancelled = self.worker_api(
                        'cancel-idempotency',
                        idempotency_key=f"broker:{row['id']}:{row['attempt']}",
                    )
                except JobsError:
                    raise Refused('CANCEL_UNCONFIRMED') from None
                if not isinstance(cancelled, dict):
                    raise Refused('CANCEL_UNCONFIRMED')
                if (cancelled.get('found') is False and cancelled.get('job_id') is None
                        and cancelled.get('state') == 'cancelled'
                        and cancelled.get('cancel_requested') is False):
                    self.db.execute('BEGIN IMMEDIATE')
                    try:
                        current_attempt = self.db.execute(
                            'SELECT job_id FROM attempts WHERE request_id=? AND attempt=?',
                            (row['id'], row['attempt']),
                        ).fetchone()
                        current = self.db.execute(
                            'SELECT state,attempt,fingerprint FROM requests '
                            'WHERE id=? AND owner=?', (row['id'], owner),
                        ).fetchone()
                        if (current is None or current['attempt'] != row['attempt']
                                or current_attempt is not None
                                or current['state'] != 'cancel_pending'):
                            raise Refused('CANCEL_UNCONFIRMED')
                        fingerprint = current['fingerprint']
                        if row['operation'] in ASR_REQUEST_OPERATIONS:
                            fingerprint = hashlib.sha256(
                                f"cancelled:{fingerprint}:{row['id']}".encode(),
                            ).hexdigest()
                        self.db.execute(
                            "UPDATE requests SET state='cancelled',fingerprint=?,updated=? "
                            'WHERE id=? AND owner=? AND attempt=? AND state=\'cancel_pending\'',
                            (fingerprint, timestamp(), row['id'], owner, row['attempt']),
                        )
                        self.db.execute(
                            'DELETE FROM asr_operation_slots WHERE request_id=?', (row['id'],),
                        )
                        self.db.commit()
                    except BaseException:
                        if self.db.in_transaction:
                            self.db.rollback()
                        raise
                    return {'request_id': row['id'], 'job_id': None, 'status': 'cancelled',
                            'cancel_requested': False}
                job_id = cancelled.get('job_id')
                state = cancelled.get('state')
                cancel_requested = cancelled.get('cancel_requested')
                if (cancelled.get('found') is not True or not isinstance(job_id, str)
                        or state not in {'queued', 'running', 'waiting_quota', 'waiting_retry',
                                         'done', 'failed', 'timed_out', 'cancelled'}
                        or type(cancel_requested) is not bool):
                    raise Refused('CANCEL_UNCONFIRMED')
                job_id = identifier(job_id)
                self.db.execute('BEGIN IMMEDIATE')
                try:
                    current = self.db.execute(
                        'SELECT * FROM requests WHERE id=? AND owner=?',
                        (row['id'], owner),
                    ).fetchone()
                    bound = self.db.execute(
                        'SELECT job_id FROM attempts WHERE request_id=? AND attempt=?',
                        (row['id'], row['attempt']),
                    ).fetchone()
                    if (current is None or current['attempt'] != row['attempt']
                            or current['state'] != 'cancel_pending'):
                        raise Refused('CANCEL_UNCONFIRMED')
                    if bound is not None and bound['job_id'] != job_id:
                        raise Refused('CANCEL_UNCONFIRMED')
                    self.db.execute(
                        'INSERT OR IGNORE INTO attempts(request_id,attempt,job_id,bound) VALUES(?,?,?,?)',
                        (row['id'], row['attempt'], job_id, timestamp()),
                    )
                    fingerprint = current['fingerprint']
                    if state == 'cancelled' and row['operation'] in ASR_REQUEST_OPERATIONS:
                        fingerprint = hashlib.sha256(
                            f"cancelled:{fingerprint}:{row['id']}".encode(),
                        ).hexdigest()
                    self.db.execute(
                        'UPDATE requests SET state=?,fingerprint=?,updated=? '
                        'WHERE id=? AND owner=? AND attempt=? AND state=\'cancel_pending\'',
                        (state, fingerprint, timestamp(), row['id'], owner, row['attempt']),
                    )
                    self.db.execute(
                        'UPDATE attempts SET state=?,checked=? '
                        'WHERE request_id=? AND attempt=? AND job_id=?',
                        (state, timestamp(), row['id'], row['attempt'], job_id),
                    )
                    if state in TERMINAL:
                        self.db.execute(
                            'DELETE FROM asr_operation_slots WHERE request_id=? AND EXISTS '
                            '(SELECT 1 FROM requests WHERE id=? AND owner=? AND attempt=?)',
                            (row['id'], row['id'], owner, row['attempt']),
                        )
                    self.db.commit()
                except BaseException:
                    if self.db.in_transaction:
                        self.db.rollback()
                    raise
                return {'request_id': row['id'], 'job_id': job_id, 'status': state,
                        'cancel_requested': cancel_requested}
            try:
                cancelled = self.worker_api('cancel', job_id=attempt['job_id'])
            except JobsError:
                raise Refused('CANCEL_UNCONFIRMED') from None
            if (not isinstance(cancelled, dict)
                    or cancelled.get('state') not in {
                        'queued', 'running', 'waiting_quota', 'waiting_retry',
                        'done', 'failed', 'timed_out', 'cancelled',
                    }
                    or type(cancelled.get('cancel_requested')) is not bool):
                raise Refused('CANCEL_UNCONFIRMED')
            self.db.execute('BEGIN IMMEDIATE')
            try:
                current = self.db.execute(
                    'SELECT * FROM requests WHERE id=? AND owner=?',
                    (row['id'], owner),
                ).fetchone()
                current_attempt = self.db.execute(
                    'SELECT job_id FROM attempts WHERE request_id=? AND attempt=?',
                    (row['id'], row['attempt']),
                ).fetchone()
                if (current is None or current['attempt'] != row['attempt']
                        or current_attempt is None
                        or current_attempt['job_id'] != attempt['job_id']):
                    raise Refused('CANCEL_UNCONFIRMED')
                state = cancelled['state']
                # A concurrent status poll may already have observed a
                # terminal outcome. Never regress it using a late cancel reply.
                if current['state'] in TERMINAL and state != current['state']:
                    state = current['state']
                fingerprint = current['fingerprint']
                if (state == 'cancelled' and current['state'] != 'cancelled'
                        and row['operation'] in ASR_REQUEST_OPERATIONS):
                    fingerprint = hashlib.sha256(
                        f"cancelled:{fingerprint}:{row['id']}".encode(),
                    ).hexdigest()
                self.db.execute(
                    'UPDATE requests SET state=?,fingerprint=?,updated=? '
                    'WHERE id=? AND owner=? AND attempt=?',
                    (state, fingerprint, timestamp(), row['id'], owner, row['attempt']),
                )
                self.db.execute(
                    'UPDATE attempts SET state=?,checked=? '
                    'WHERE request_id=? AND attempt=? AND job_id=?',
                    (state, timestamp(), row['id'], row['attempt'], attempt['job_id']),
                )
                if state in TERMINAL:
                    self.db.execute(
                        'DELETE FROM asr_operation_slots WHERE request_id=? AND EXISTS '
                        '(SELECT 1 FROM requests WHERE id=? AND owner=? AND attempt=?)',
                        (row['id'], row['id'], owner, row['attempt']),
                    )
                self.db.commit()
            except BaseException:
                if self.db.in_transaction:
                    self.db.rollback()
                raise
            return {'request_id': row['id'], 'job_id': attempt['job_id'],
                    'status': state,
                    'cancel_requested': cancelled['cancel_requested'] is True}
        if status['status'] in ACTIVE:
            if row['operation'] == 'embed':
                renewal = self.db.execute(
                    'SELECT base_fingerprint FROM embed_renewals WHERE request_id=?',
                    (row['id'],),
                ).fetchone()
                expected_fingerprint = renewal[0] if renewal else row['fingerprint']
                self._embed_source_for_request(owner, row, expected_fingerprint)
            elif row['operation'] in {'asr_embed', 'managed_asr_embed'}:
                self._asr_embed_source_for_request(owner, row, row['fingerprint'])
            elif row['operation'] == 'document_embed':
                active_argv = json.loads(row['argv'])
                project = self._argv_project(active_argv)
                self._validate_document_embed_request(owner, row, project)
            elif row['operation'] == 'document_import':
                active_argv = json.loads(row['argv'])
                project = self._argv_project(active_argv)
                self._validate_document_import_request(owner, row, project)
            return self.dispatch(row)
        if row['attempt'] >= MAX_ATTEMPTS:
            raise Refused('RETRY_LIMIT')
        if not status['retryable']:
            raise Refused('RETRY_NOT_ALLOWED')
        saved_argv = json.loads(row['argv'])
        project = self._argv_project(saved_argv)
        operation = row['operation']
        renewal = self.db.execute(
            'SELECT base_fingerprint FROM embed_renewals WHERE request_id=?', (row['id'],),
        ).fetchone()
        expected_fingerprint = renewal[0] if renewal else row['fingerprint']
        if operation == 'document_embed':
            self._validate_document_embed_request(owner, row, project)
            entry, fingerprint, chat, topic = {}, row['fingerprint'], None, None
            candidates = []
        elif operation == 'document_import':
            self._validate_document_import_request(owner, row, project)
            entry, fingerprint, chat, topic = {}, row['fingerprint'], None, None
            candidates = []
        elif operation == 'project-search':
            entry, fingerprint, chat, topic = {'project': project}, None, None, None
            candidates = []
        else:
            candidates = self._retry_source_candidates(owner, row['source'], project)
            if not candidates:
                raise Refused('SOURCE_REVISION_CHANGED')
            if operation in ASR_REQUEST_OPERATIONS:
                if operation in ASR_MANAGED_OPERATIONS:
                    # Managed ASR requests are bound to a project registration.
                    # _require_request_project already rechecked both the grant
                    # and registration before this retry path.
                    candidates = candidates[:1]
                else:
                    candidates = [
                        candidate for candidate in candidates
                        if candidate[0].get('asr_enabled') is True
                    ]
                    if not candidates:
                        raise Refused('ASR_NOT_ENABLED')
            entry, fingerprint, chat, topic = candidates[0]
        if operation == 'ingest' and chat is None:
            # External reruns add a uniqueness suffix to the request fingerprint;
            # validate the source revision against its unsuffixed base.
            selected = next((candidate for candidate in candidates
                             if candidate[2] is None and
                             self._base_fingerprint(expected_fingerprint) in
                             (self._source_fingerprint_variants(row['source'], candidate[0])
                              | {candidate[1]})), None)
            if selected is None:
                raise Refused('SOURCE_REVISION_CHANGED')
            entry, fingerprint, chat, topic = selected
        elif operation == 'ingest':
            selected = None
            revision = ''
            for candidate in candidates:
                candidate_entry, candidate_fingerprint, candidate_chat, candidate_topic = candidate
                if candidate_chat is None:
                    continue
                candidate_revision = media_revision(
                    self.root, candidate_chat, candidate_topic,
                )
                current = (hashlib.sha256(
                    (candidate_fingerprint + candidate_revision).encode()
                ).hexdigest() if candidate_revision else candidate_fingerprint)
                if '--dry-run' in saved_argv:
                    current = f'{current}:dry-run'
                if current == expected_fingerprint:
                    selected = candidate
                    revision = candidate_revision
                    break
            if selected is None:
                raise Refused('SOURCE_REVISION_CHANGED')
            entry, fingerprint, chat, topic = selected
            self.stage(row['source'], entry, fingerprint, chat, topic, revision)
        elif operation in {
            'asr_pilot', 'asr_full', 'managed_asr_pilot', 'managed_asr_full',
        }:
            meta = self.db.execute(
                'SELECT input_fingerprint FROM asr_request_meta WHERE request_id=?',
                (row['id'],),
            ).fetchone()
            if meta is None:
                raise Refused('ASR_REQUEST_METADATA_MISSING')
            selected = None
            for candidate in candidates:
                candidate_entry, candidate_fingerprint, candidate_chat, candidate_topic = candidate
                revision = media_revision(self.root, candidate_chat, candidate_topic)
                staged = self.stage(
                    row['source'], candidate_entry, candidate_fingerprint,
                    candidate_chat, candidate_topic, revision,
                )
                plan, _workspace = self.asr_workspace(
                    row['source'], candidate_entry, staged,
                    candidate_fingerprint, revision,
                )
                if plan['input_fingerprint'] == meta[0]:
                    selected = candidate
                    break
            if selected is None:
                raise Refused('SOURCE_REVISION_CHANGED')
            entry, fingerprint, chat, topic = selected
        elif operation in {'asr_embed', 'managed_asr_embed'}:
            entry, fingerprint, chat, topic = self._asr_embed_source_for_request(
                owner, row, expected_fingerprint,
            )
        elif operation == 'project-search':
            self._validate_project_search_retry(row, saved_argv, project)
        elif operation == 'search':
            argv = json.loads(row['argv'])
            parsed_source = parse_source_id(row['source'])
            document_source = DOCUMENT_SOURCE_RE.fullmatch(row['source']) is not None
            source_kind = (
                parsed_source.provider if parsed_source is not None
                else 'document' if document_source
                else 'telegram' if telegram_export_source(row['source']) is not None
                else None
            )
            if (not isinstance(argv, list) or len(argv) < 11 or argv[0] != 'search'
                    or source_kind is None
                    or not isinstance(project, str) or entry.get('project') != project
                    or argv[2:4] != ['--project', project]
                    or argv[4] != '--limit' or argv[6:8] != ['--source-kind', source_kind]
                    or argv[8:10] != ['--source-id', row['source']] or argv[-1] != '--json'):
                raise Refused('SOURCE_REVISION_CHANGED')
            query = argv[1]
            if (not isinstance(query, str) or not query or query != query.strip()
                    or len(query) > SEARCH_MAX_QUERY_CHARS
                    or any(ord(char) < 32 or ord(char) == 127 for char in query)
                    or query.lstrip().startswith('-')):
                raise Refused('SOURCE_REVISION_CHANGED')
            try:
                limit = int(argv[5])
            except (TypeError, ValueError):
                raise Refused('SOURCE_REVISION_CHANGED') from None
            if not 1 <= limit <= SEARCH_MAX_LIMIT or str(limit) != argv[5]:
                raise Refused('SOURCE_REVISION_CHANGED')
            try:
                _unused_limit, document_filters = _parse_search_tail(argv[10:-1])
            except Refused:
                raise Refused('SOURCE_REVISION_CHANGED') from None
            if document_filters and not document_source:
                raise Refused('SOURCE_REVISION_CHANGED')
            if (document_source and document_filters.get('document_id') is not None
                    and document_filters['document_id'] != entry.get('document_id')):
                raise Refused('SOURCE_REVISION_CHANGED')
            current = search_fingerprint(
                row['source'], project, query, limit, document_filters,
            )
            if self._base_fingerprint(expected_fingerprint) != current:
                raise Refused('SOURCE_REVISION_CHANGED')
        elif operation == 'embed':
            entry, fingerprint, chat, topic = self._embed_source_for_request(
                owner, row, expected_fingerprint,
            )
        elif operation == 'document_embed':
            pass
        elif operation == 'document_import':
            pass
        else:
            raise Refused('RETRY_NOT_ALLOWED')
        active_operations = (
            ASR_REQUEST_OPERATIONS
            if operation in ASR_REQUEST_OPERATIONS
            else {operation}
        )
        for active in self.db.execute(
            'SELECT * FROM requests WHERE owner=? AND source=? AND id<>?',
            (owner, row['source'], row['id']),
        ).fetchall():
            if active['operation'] not in active_operations:
                continue
            if self._argv_project(json.loads(active['argv'])) != project:
                continue
            if self.status(active)['status'] not in TERMINAL:
                raise Refused('SOURCE_BUSY')
        if operation in ASR_REQUEST_OPERATIONS:
            family = self._asr_family(operation)
            active_asr = self._active_asr_request(
                row['source'], project, family, exclude_request_id=row['id'],
            )
            if active_asr is not None:
                raise Refused('ASR_ACTIVE')
        self.db.execute('BEGIN IMMEDIATE')
        retry_already_started = None
        try:
            current = self.db.execute(
                'SELECT * FROM requests WHERE id=? AND owner=?',
                (row['id'], owner),
            ).fetchone()
            if current is None:
                raise Refused('REQUEST_NOT_FOUND')
            if current['attempt'] != row['attempt']:
                # Another retry won after both callers observed the same
                # terminal attempt. Preserve the current project/source
                # authorization, then return that attempt's stable job ID.
                self._require_request_project(owner, current)
                if current['operation'] in ASR_STATIC_OPERATIONS:
                    self._require_static_asr_enabled(current)
                if current['operation'] == 'document_embed':
                    self._validate_document_embed_request(owner, current, project)
                if current['state'] in ACTIVE:
                    retry_already_started = current
                    self.db.rollback()
                else:
                    raise Refused('RETRY_NOT_ALLOWED')
            elif current['state'] in {'cancel_pending', 'cancelled'}:
                raise Refused('RETRY_NOT_ALLOWED')
            elif current['state'] != 'failed':
                raise Refused('RETRY_NOT_ALLOWED')
            if retry_already_started is not None:
                pass
            else:
                if current['attempt'] >= MAX_ATTEMPTS:
                    raise Refused('RETRY_LIMIT')
            if operation in ASR_REQUEST_OPERATIONS:
                if retry_already_started is None:
                    slot = self.db.execute(
                        'SELECT request_id FROM asr_operation_slots '
                        'WHERE project=? AND source=?',
                        (project, row['source']),
                    ).fetchone()
                    if slot is not None and slot['request_id'] != row['id']:
                        raise Refused('ASR_ACTIVE')
                    if slot is None:
                        self.db.execute(
                            'INSERT INTO asr_operation_slots '
                            '(project,source,family,request_id,owner,operation,fingerprint,created) '
                            'VALUES(?,?,?,?,?,?,?,?)',
                            (project, row['source'], self._asr_family(operation), row['id'],
                             owner, operation, row['fingerprint'], timestamp()),
                        )
            if retry_already_started is None:
                changed = self.db.execute(
                    "UPDATE requests SET attempt=attempt+1,state='submitting',counts='{}',"
                    'error_code=NULL,updated=? WHERE id=? AND owner=? AND attempt=? AND state=?',
                    (timestamp(), row['id'], owner, row['attempt'], current['state']),
                )
                if changed.rowcount != 1:
                    raise Refused('RETRY_NOT_ALLOWED')
                self.db.commit()
        except BaseException:
            if self.db.in_transaction:
                self.db.rollback()
            raise
        if retry_already_started is not None:
            return self.dispatch(retry_already_started)
        return self.dispatch(self.row(owner, row['id']))


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        self.request.settimeout(5)
        allowed_peer = False
        audit_owner = 'client'
        command, args = '', []
        audit_seq = None
        try:
            line, credentials = _receive_broker_request(self.request)
            _pid, uid, gid = credentials
            audit_owner = _broker_peer_role(
                uid, gid,
                client_uids=self.server.client_uids,
                transfer_uid=getattr(self.server, 'document_transfer_uid', None),
                transfer_gid=getattr(self.server, 'document_transfer_gid', None),
                telegram_transfer_uid=getattr(self.server, 'telegram_transfer_uid', None),
                telegram_transfer_gid=getattr(self.server, 'telegram_transfer_gid', None),
            )
            allowed_peer = True
            tokens = json.loads(line.decode('utf-8'))
            if not isinstance(tokens, list) or not 1 <= len(tokens) <= 5 or not all(
                isinstance(v, str) and len(v) <= 180 for v in tokens
            ):
                raise Refused('INVALID_REQUEST')
            command, *args = tokens
            _validate_peer_command(audit_owner, command)
            try:
                audit_seq = self.server.broker.audit_start(audit_owner, command)
            except sqlite3.Error:
                raise Refused('AUDIT_UNAVAILABLE') from None
            response = {'ok': True, **self.server.broker.handle('client', command, *args)}
            probe = response.get('probe')
            if command == 'provider-health' and probe and probe.get('status') in {'error', 'refused'}:
                response.update(ok=False, error_code=probe['error_code'])
        except Refused as exc:
            response = {'ok': False, 'error_code': str(exc)}
        except (json.JSONDecodeError, UnicodeError):
            response = {'ok': False, 'error_code': 'INVALID_REQUEST'}
        except Exception:
            response = {'ok': False, 'error_code': 'BROKER_OPERATION_FAILED'}
        if allowed_peer:
            try:
                self.server.broker.audit(audit_owner, command, args, response, seq=audit_seq)
            except sqlite3.Error:
                response = {'ok': False, 'error_code': 'AUDIT_UNAVAILABLE'}
        with contextlib.suppress(OSError):
            self.wfile.write((json.dumps(response) + '\n').encode())


def main():
    os.umask(0o077)
    with (ROOT / 'broker' / 'broker.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if (not hasattr(socket, 'SO_PASSCRED') or not hasattr(socket, 'SCM_CREDENTIALS')
                or not getattr(socket, 'MSG_CMSG_CLOEXEC', 0)):
            raise JobsError('Kernel per-message credentials are unavailable')
        client_uids = _broker_client_uids(
            os.environ.get('KIBER_ANALYST_BROKER_PEER_UID'),
            os.environ.get('KIBER_ANALYST_BROKER_CLIENT_UIDS'),
            default_uid=os.getuid(),
        )
        transfer_uid, transfer_gid = _transfer_peer_identity(
            os.environ.get('KIBER_ANALYST_DOCUMENT_TRANSFER_UID'),
            os.environ.get('KIBER_ANALYST_DOCUMENT_TRANSFER_GID'),
            client_uids=client_uids,
        )
        telegram_transfer_uid, telegram_transfer_gid = _telegram_transfer_peer_identity(
            os.environ.get('KIBER_ANALYST_TELEGRAM_TRANSFER_UID'),
            os.environ.get('KIBER_ANALYST_TELEGRAM_TRANSFER_GID'),
            client_uids=client_uids,
        )
        _validate_restricted_peer_identities(
            (transfer_uid, transfer_gid),
            (telegram_transfer_uid, telegram_transfer_gid),
        )
        project_policy = read_project_access_policy(PROJECT_ACCESS)
        broker = Broker(ROOT, registry(CONFIG), project_policy=project_policy)
        staging = ROOT / 'imports' / '.broker'
        for candidate in staging.iterdir():
            if candidate.name.startswith('.stage-'):
                private(candidate.lstat(), directory=True)
                shutil.rmtree(candidate)
        SOCKET.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        SOCKET.unlink(missing_ok=True)
        with _BrokerUnixStreamServer(str(SOCKET), Handler) as server:
            server.client_uids = client_uids
            server.document_transfer_uid = transfer_uid
            server.document_transfer_gid = transfer_gid
            server.telegram_transfer_uid = telegram_transfer_uid
            server.telegram_transfer_gid = telegram_transfer_gid
            server.broker = broker
            SOCKET.chmod(0o660)
            server.serve_forever()


if __name__ == '__main__':
    main()
