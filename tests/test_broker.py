from __future__ import annotations

import hashlib
import json
import os
import uuid
from pathlib import Path

import pytest

from kiber_analyst import broker
from kiber_analyst.media_limits import DEFAULT_TELEGRAM_MEDIA_BYTES

SOURCE = 'telegram:-1009000:topic:1'


@pytest.fixture
def setup(tmp_path, monkeypatch):
    monkeypatch.setattr(broker, 'RESERVE', 0)
    src = tmp_path / 'imports' / '-1009000' / '1'
    payload = b'synthetic audio'
    media = {'path': 'media/1/a.ogg', 'size': len(payload),
             'sha256': hashlib.sha256(payload).hexdigest(),
             'type': 'voice_message', 'size_bytes': len(payload),
             'max_file_bytes': broker.DEFAULT_TELEGRAM_MEDIA_BYTES}
    messages = (json.dumps({
        'chat_id': '-1009000', 'date': '2026-01-01T00:00:00Z',
        'message_id': 1, 'media': media, 'reply_to_message_id': None,
        'sender_id': 1, 'sender_name': 'Fixture author',
        'text': 'Fixture transcript source', 'topic_id': 1,
    }, separators=(',', ':')) + '\n').encode()
    services = b''
    hashes = {
        'messages.jsonl': hashlib.sha256(messages).hexdigest(),
        'services.jsonl': hashlib.sha256(services).hexdigest(),
    }
    manifest = {
        'export_version': 1, 'source_id': SOURCE, 'chat_id': '-1009000',
        'topic_id': 1, 'scope': 'topic', 'scope_before': None,
        'complete': True, 'range_complete': True, 'errors': [],
        'media_requested': True, 'max_file_bytes': broker.DEFAULT_TELEGRAM_MEDIA_BYTES,
        'message_count': 1, 'messages_sha256': hashes['messages.jsonl'],
    }
    manifest_bytes = (json.dumps(manifest, sort_keys=True) + '\n').encode()
    hashes['manifest.json'] = hashlib.sha256(manifest_bytes).hexdigest()
    files = {
        'messages.jsonl': messages,
        'services.jsonl': services,
        'manifest.json': manifest_bytes,
        'services_manifest.json': (json.dumps({
            'source_id': SOURCE, 'chat_id': -1009000, 'topic_id': 1,
            'scope': 'topic', 'complete': True, 'range_complete': True,
            'scope_before': None, 'errors': [], 'event_count': 0,
            'services_sha256': hashes['services.jsonl'],
        }, sort_keys=True) + '\n').encode(),
    }
    for directory in (src / 'media/1', tmp_path / 'broker', tmp_path / 'imports/.broker'):
        directory.mkdir(parents=True)
        for ancestor in (directory, *directory.parents):
            if ancestor == tmp_path:
                break
            ancestor.chmod(0o700)
    tmp_path.chmod(0o700)
    for name, value in {**files, 'media/1/a.ogg': payload}.items():
        (src / name).write_bytes(value)
        (src / name).chmod(0o600)
    jobs = {}
    argv_log = []

    def submit(argv, *, idempotency_key):
        jid = str(uuid.uuid5(uuid.NAMESPACE_OID, idempotency_key))
        jobs.setdefault(jid, {'state': 'queued'})
        argv_log.append(argv)
        return {'job_id': jid}

    def api(action, *, job_id):
        return jobs[job_id]

    instance = broker.Broker(tmp_path, {SOURCE: {'project': 'fixture', 'hashes': hashes}}, api, submit)
    yield instance, src, jobs, argv_log
    instance.db.close()


def test_owned_chain_and_idempotency(setup):
    app, src, jobs, argv = setup
    with pytest.raises(broker.Refused, match='INGEST_REQUIRED'):
        app.handle('client', 'embed', SOURCE)
    first = app.handle('client', 'ingest', SOURCE)
    assert first == app.handle('client', 'ingest', SOURCE)
    staged = Path(argv[0][3])
    assert staged != src and (staged / 'media/1/a.ogg').read_bytes() == b'synthetic audio'
    assert (staged.stat().st_mode & 0o777, (staged / 'messages.jsonl').stat().st_mode & 0o777) == (0o700, 0o600)
    with pytest.raises(broker.Refused, match='REQUEST_NOT_FOUND'):
        app.handle('another-owner', 'job-status', first['request_id'])
    with pytest.raises(broker.Refused, match='REQUEST_NOT_FOUND'):
        app.handle('client', 'job-status', first['job_id'])
    jobs[first['job_id']].update(state='done', inserted=1, service_events=1, path='private', sql='private')
    assert app.handle('client', 'job-status', first['request_id'])['counts'] == {
        'inserted': 1, 'service_events': 1,
    }
    embedding = app.handle('client', 'embed', SOURCE)
    assert embedding == app.handle('client', 'embed', SOURCE)
    assert argv[-1][0] == 'embed' and first['job_id'] in argv[-1][2]


def test_managed_document_embedding_is_project_scoped_and_revision_bound(tmp_path: Path) -> None:
    root = tmp_path
    (root / 'broker').mkdir(mode=0o700)
    extraction = '00000000-0000-0000-0000-000000000901'
    jobs: dict[str, dict] = {}
    submitted: list[tuple[list[str], str]] = []
    overview = {
        'source_id': 'document:manual', 'project': 'project-a',
        'document_id': '00000000-0000-0000-0000-000000000902',
        'current_version': 1,
        'versions': [{
            'version': 1, 'version_id': '00000000-0000-0000-0000-000000000903',
            'extraction_id': extraction, 'is_current': True,
            'extraction_version': 1,
            'extractions': [{'extraction_id': extraction, 'extraction_version': 1}],
            'extraction_status': 'complete', 'segments': 2,
            'document_status': 'undetermined', 'nonempty': 2,
            'embeddings': 0, 'nonempty_without_embeddings': 2,
        }],
    }

    def api(action: str, **kwargs):
        if action == 'project-catalog':
            return {'projects': [{'slug': 'project-a'}]}
        if action == 'document-source-overview':
            if kwargs.get('project') != 'project-a':
                raise broker.JobsError('no project')
            return overview
        if action == 'status':
            return jobs[kwargs['job_id']]
        if action == 'result':
            result = dict(jobs[kwargs['job_id']])
            if result.get('error_code'):
                result['error'] = {'category': result['error_code']}
            return result
        raise AssertionError(action)

    def submit(argv: list[str], *, idempotency_key: str):
        jid = str(uuid.uuid5(uuid.NAMESPACE_OID, idempotency_key))
        jobs.setdefault(jid, {'state': 'queued', 'progress': {}})
        submitted.append((argv, idempotency_key))
        return {'job_id': jid}

    app = broker.Broker(
        root, {}, api, submit, authorized_projects={'project-a'},
    )
    try:
        registered = app.handle('client', 'source-add', 'document:manual', 'project-a')
        assert registered['provider'] == 'document'
        assert registered['registered'] is True
        assert app.handle('client', 'source-status', 'document:manual', 'project-a')['current_version'] == 1

        first = app.handle('client', 'document-embed', 'document:manual', 'project-a')
        replay = app.handle('client', 'document-embed', 'document:manual', 'project-a')
        assert first['job_id'] == replay['job_id']
        assert replay['idempotent'] is True
        assert len(submitted) == 1
        assert submitted[0][0] == [
            'document', 'embed', '--source-id', 'document:manual',
            '--project', 'project-a', '--version', '1',
            '--extraction-version', '1',
            '--extraction-id', extraction,
        ]

        jobs[first['job_id']] = {
            'state': 'failed', 'error_code': 'rate_limited', 'progress': {},
        }
        app.status(app.row('client', first['request_id']))
        jobs[first['job_id']]['state'] = 'failed'
        jobs[first['job_id']]['error_code'] = 'rate_limited'
        retried = app.handle('client', 'retry', first['request_id'])
        assert retried['attempt'] == 2
        assert len(submitted) == 2

        overview['versions'][0]['extractions'][0]['extraction_id'] = (
            '00000000-0000-0000-0000-000000000904'
        )
        with pytest.raises(broker.Refused, match='SOURCE_REVISION_CHANGED'):
            app.handle('client', 'retry', first['request_id'])

        app.authorized_projects.clear()
        with pytest.raises(broker.Refused, match='PROJECT_NOT_ALLOWED'):
            app.handle('client', 'document-embed', 'document:manual', 'project-a')
    finally:
        app.db.close()


def test_staging_reuse_rechecks_media_bytes(setup):
    app, _source_dir, _jobs, _argv = setup
    entry, fingerprint, chat, topic = app.source(SOURCE)
    staged = app.stage(SOURCE, entry, fingerprint, chat, topic)
    media_file = staged / 'media/1/a.ogg'
    media_file.write_bytes(b'synthetic audix')
    media_file.chmod(0o600)

    with pytest.raises(broker.Refused, match='DATA_MISMATCH'):
        app.stage(SOURCE, entry, fingerprint, chat, topic)


def _write_resume_checkpoint(src: Path, app: broker.Broker, *, version: int = 2) -> bytes:
    resume = src / 'media-resume'
    resume.mkdir(mode=0o700)
    registered_hashes = dict(app.sources[SOURCE]['hashes'])
    inputs = dict(registered_hashes)
    service_manifest_sha = hashlib.sha256((src / 'services_manifest.json').read_bytes()).hexdigest()
    if version == 2:
        inputs['services_manifest.json'] = service_manifest_sha
    checkpoint = json.dumps({
        'version': version, 'source_id': SOURCE, 'inputs': inputs,
        'records': {}, 'requested_max_file_bytes': broker.DEFAULT_TELEGRAM_MEDIA_BYTES,
        'over_limit_message_ids': [],
    }, sort_keys=True).encode() + b'\n'
    (resume / 'status.json').write_bytes(checkpoint)
    (resume / 'status.json').chmod(0o600)
    return checkpoint


def _write_recovered_media_fixture(
    app: broker.Broker,
    src: Path,
    *,
    media_root: str = 'media-resume',
    receipt_path: str | None = None,
) -> Path:
    """Turn the fixture attachment into a skipped source with one receipt."""
    message_path = src / 'messages.jsonl'
    message = json.loads(message_path.read_bytes())
    payload = b'recovered fixture audio'
    digest = hashlib.sha256(payload).hexdigest()
    message['media'] = {
        'path': None, 'size': None, 'sha256': None, 'type': 'voice_message',
        'size_bytes': None, 'max_file_bytes': broker.DEFAULT_TELEGRAM_MEDIA_BYTES,
        'export_status': 'skipped', 'reason': 'unknown_size',
    }
    message_bytes = (json.dumps(message, separators=(',', ':')) + '\n').encode()
    message_path.write_bytes(message_bytes)
    message_path.chmod(0o600)

    manifest_path = src / 'manifest.json'
    manifest = json.loads(manifest_path.read_bytes())
    manifest['messages_sha256'] = hashlib.sha256(message_bytes).hexdigest()
    manifest_bytes = (json.dumps(manifest, sort_keys=True) + '\n').encode()
    manifest_path.write_bytes(manifest_bytes)
    manifest_path.chmod(0o600)

    hashes = {
        'manifest.json': hashlib.sha256(manifest_bytes).hexdigest(),
        'messages.jsonl': hashlib.sha256(message_bytes).hexdigest(),
        'services.jsonl': hashlib.sha256((src / 'services.jsonl').read_bytes()).hexdigest(),
    }
    services_manifest_sha = hashlib.sha256(
        (src / 'services_manifest.json').read_bytes()
    ).hexdigest()
    filename = receipt_path or f'{media_root}/1/a.ogg'
    media_file = src / filename
    media_file.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    media_file.parent.chmod(0o700)
    media_file.write_bytes(payload)
    media_file.chmod(0o600)

    resume = src / 'media-resume'
    resume.mkdir(mode=0o700, exist_ok=True)
    resume.chmod(0o700)
    checkpoint = {
        'version': 2,
        'source_id': SOURCE,
        'inputs': {**hashes, 'services_manifest.json': services_manifest_sha},
        'requested_max_file_bytes': broker.DEFAULT_TELEGRAM_MEDIA_BYTES,
        'over_limit_message_ids': [],
        'records': {'1': {
            'path': filename, 'size': len(payload), 'sha256': digest,
            'type': 'voice_message', 'max_file_bytes': broker.DEFAULT_TELEGRAM_MEDIA_BYTES,
            'export_status': 'downloaded',
        }},
    }
    status_path = resume / 'status.json'
    status_path.write_text(json.dumps(checkpoint, sort_keys=True) + '\n', encoding='utf-8')
    status_path.chmod(0o600)
    app.sources[SOURCE] = {'project': 'fixture', 'hashes': hashes}
    return media_file


def _source_tree_snapshot(root: Path) -> dict[str, tuple[str, int, str | None]]:
    snapshot = {}
    for path in sorted(root.rglob('*')):
        relative = path.relative_to(root).as_posix()
        mode = path.lstat().st_mode & 0o777
        if path.is_symlink():
            snapshot[relative] = ('symlink', mode, os.readlink(path))
        elif path.is_dir():
            snapshot[relative] = ('directory', mode, None)
        else:
            snapshot[relative] = (
                'file', mode, hashlib.sha256(path.read_bytes()).hexdigest(),
            )
    return snapshot


@pytest.mark.parametrize('media_root', ['media', 'media-resume'])
def test_reindex_verifies_recovered_media_at_its_recorded_root(setup, media_root):
    app, src, _jobs, _argv = setup
    _write_recovered_media_fixture(app, src, media_root=media_root)
    app.worker_api = lambda action, **_kwargs: {
        'messages': 1, 'unique_messages': 1, 'service_events': 0,
        'documents': 1, 'messages_with_media': 1,
    }
    before = _source_tree_snapshot(src)

    first = app.handle('client', 'reindex', SOURCE)
    second = app.handle('client', 'reindex', SOURCE)

    assert first == second
    assert first['integrity'] == {
        'media_sha256_verified': 1, 'messages_match': True,
        'service_events_match': True, 'ingested_media_match': True,
    }
    assert _source_tree_snapshot(src) == before


@pytest.mark.parametrize('media_root', ['media', 'media-resume'])
@pytest.mark.parametrize('damage', ['missing', 'changed', 'symlink'])
def test_reindex_rejects_missing_changed_or_symlinked_recovered_media(
    setup, tmp_path, media_root, damage,
):
    app, src, _jobs, _argv = setup
    media_file = _write_recovered_media_fixture(app, src, media_root=media_root)
    if damage == 'missing':
        media_file.unlink()
    elif damage == 'changed':
        media_file.write_bytes(b'modified fixture audio')
        media_file.chmod(0o600)
    else:
        target = tmp_path / 'outside-file.ogg'
        target.write_bytes(b'recovered fixture audio')
        target.chmod(0o600)
        media_file.unlink()
        media_file.symlink_to(target)
    app.worker_api = lambda action, **_kwargs: {
        'messages': 1, 'unique_messages': 1, 'service_events': 0,
        'documents': 1, 'messages_with_media': 1,
    }
    before = _source_tree_snapshot(src)

    with pytest.raises(broker.Refused, match='DATA_MISMATCH'):
        app.handle('client', 'reindex', SOURCE)

    assert _source_tree_snapshot(src) == before


def test_reindex_rejects_traversal_in_recovered_media_receipt(setup):
    app, src, _jobs, _argv = setup
    _write_recovered_media_fixture(
        app, src, media_root='media-resume',
        receipt_path='media-resume/1/../a.ogg',
    )
    app.worker_api = lambda action, **_kwargs: {
        'messages': 1, 'unique_messages': 1, 'service_events': 0,
        'documents': 1, 'messages_with_media': 1,
    }
    before = _source_tree_snapshot(src)

    with pytest.raises(broker.Refused, match='MEDIA_CHECKPOINT_MISMATCH'):
        app.handle('client', 'reindex', SOURCE)

    assert _source_tree_snapshot(src) == before


@pytest.mark.parametrize('version', [1, 2])
def test_inspect_source_accepts_legacy_and_v2_resume_hash_sets(setup, version):
    app, src, _jobs, _argv = setup
    _write_resume_checkpoint(src, app, version=version)
    app.worker_api = lambda action, **_kwargs: {
        'messages': 1, 'unique_messages': 1, 'service_events': 0,
        'documents': 1, 'messages_with_media': 1,
    } if action == 'source-overview' else {}

    media = app.handle('client', 'media-status', SOURCE)
    status = app.handle('client', 'source-status', SOURCE)
    integrity = app.handle('client', 'reindex', SOURCE)['integrity']

    assert media['recovered'] == 0 and media['missing'] == 0
    assert status['staging']['media_resume_sha256'] == hashlib.sha256(
        (src / 'media-resume' / 'status.json').read_bytes()
    ).hexdigest()
    assert status['export']['sha256']['services_manifest.json'] == hashlib.sha256(
        (src / 'services_manifest.json').read_bytes()
    ).hexdigest()
    assert integrity == {
        'media_sha256_verified': 1, 'messages_match': True,
        'service_events_match': True, 'ingested_media_match': True,
    }


def test_inspect_source_rejects_modified_v2_services_manifest(setup):
    app, src, _jobs, _argv = setup
    _write_resume_checkpoint(src, app, version=2)
    service_manifest = json.loads((src / 'services_manifest.json').read_bytes())
    service_manifest['tampered'] = True
    (src / 'services_manifest.json').write_text(json.dumps(service_manifest) + '\n')
    (src / 'services_manifest.json').chmod(0o600)

    with pytest.raises(broker.Refused, match='MEDIA_CHECKPOINT_MISMATCH'):
        app.handle('client', 'media-status', SOURCE)


@pytest.mark.parametrize('malformation', ['missing', 'invalid_json'])
def test_inspect_source_rejects_missing_or_malformed_services_manifest(setup, malformation):
    app, src, _jobs, _argv = setup
    _write_resume_checkpoint(src, app, version=2)
    manifest = src / 'services_manifest.json'
    if malformation == 'missing':
        manifest.unlink()
        expected_error = 'DATA_MISMATCH'
    else:
        manifest.write_bytes(b'{not-json}\n')
        manifest.chmod(0o600)
        expected_error = 'SERVICES_MANIFEST_INVALID'

    with pytest.raises(broker.Refused, match=expected_error):
        app.handle('client', 'source-status', SOURCE)


@pytest.mark.parametrize("size", [100 * 1024**2, 100 * 1024**2 + 1, 4_000_000_000])
def test_media_items_enforces_export_ceiling_not_asr_ceiling(size):
    row = {
        "message_id": 9,
        "media": {
            "path": "media/9/payload.bin", "size": size,
            "max_file_bytes": 4_000_000_000, "sha256": "a" * 64,
        },
    }

    assert list(broker.media_items((json.dumps(row) + "\n").encode(), 4_000_000_000)) == [
        (["media", "9", "payload.bin"], size, "a" * 64)
    ]


def test_media_items_rejects_size_above_selected_or_absolute_limit():
    for size, selected in ((101, 100), (4_000_000_001, 4_000_000_001)):
        row = {"message_id": 9, "media": {
            "path": "media/9/payload.bin", "size": size,
            "max_file_bytes": selected, "sha256": "b" * 64,
        }}
        with pytest.raises(broker.Refused, match="UNSAFE_MEDIA"):
            list(broker.media_items((json.dumps(row) + "\n").encode(), 4_000_000_000))


def test_media_items_cannot_exceed_the_selected_manifest_limit():
    row = {"message_id": 9, "media": {
        "path": "media/9/payload.bin", "size": DEFAULT_TELEGRAM_MEDIA_BYTES + 1,
        "max_file_bytes": 4_000_000_000, "sha256": "c" * 64,
    }}
    with pytest.raises(broker.Refused, match="UNSAFE_MEDIA"):
        list(broker.media_items((json.dumps(row) + "\n").encode(), 100))

    row["media"]["size"] = DEFAULT_TELEGRAM_MEDIA_BYTES + 1
    row["media"]["max_file_bytes"] = DEFAULT_TELEGRAM_MEDIA_BYTES + 1
    with pytest.raises(broker.Refused, match="UNSAFE_MEDIA"):
        list(broker.media_items((json.dumps(row) + "\n").encode()))


def test_retry_requires_transient_classification_and_stops_at_three(setup):
    app, _, jobs, _ = setup
    original = app.handle('client', 'ingest', SOURCE)
    request_id = original['request_id']
    jobs[original['job_id']].update(state='failed', error={'category': 'worker_error', 'message': 'private'})
    with pytest.raises(broker.Refused, match='RETRY_NOT_ALLOWED'):
        app.handle('client', 'retry', request_id)
    current = original
    for expected_attempt in (2, 3):
        jobs[current['job_id']].update(state='failed', error={'category': 'transient_database_error'})
        current = app.handle('client', 'retry', request_id)
        assert current['attempt'] == expected_attempt
    jobs[current['job_id']].update(state='failed', error={'category': 'transient_database_error'})
    with pytest.raises(broker.Refused, match='RETRY_LIMIT'):
        app.handle('client', 'retry', request_id)


@pytest.mark.parametrize('limit_text', ['1', '5', '50'])
def test_source_search_uses_worker_and_returns_only_provenance_fields(setup, limit_text):
    app, _src, _jobs, argv_log = setup
    results = [{
        'source_id': SOURCE, 'chat_id': '-1009000', 'chat_title': 'Example Group',
        'topic_id': '1', 'topic_title': 'Example topic',
        'message_id': str(index + 1), 'author': 'Example Author',
        'posted_at': '2020-01-02T12:00:00+03:00', 'score': 0.42,
        'text': 'fixture match', 'url': 'private-url', 'document_id': 'private-id',
    } for index in range(50)]
    app.worker_api = lambda action, **kwargs: (
        {'documents': 1} if action == 'source-overview' else
        {'state': 'done'} if action == 'status' else {
            'mode': 'hybrid', 'degraded': False, 'degraded_reason': None,
            'results': results,
        }
    )
    result = app.handle('client', 'search', SOURCE, 'Example Station', limit_text)
    assert result['mode'] == 'hybrid' and result['degraded'] is False
    assert result['result_count'] == int(limit_text)
    assert len(result['results']) == int(limit_text)
    item = result['results'][0]
    assert item['source_id'] == SOURCE and item['message_id'] == '1'
    assert item['chat_title'] == 'Example Group'
    assert item['topic_title'] == 'Example topic'
    assert item['date'] == '2020-01-02T12:00:00+03:00'
    assert 'url' not in item and 'document_id' not in item
    assert argv_log[0][0] == 'search'
    assert argv_log[0][1] == 'Example Station'
    assert argv_log[0][argv_log[0].index('--source-id') + 1] == SOURCE
    assert argv_log[0][argv_log[0].index('--limit') + 1] == limit_text


def test_search_requeries_identical_query_and_preserves_audit_across_code_version_change(setup, monkeypatch):
    app, _src, jobs, argv_log = setup
    current_title = ['Старая группа']
    results_by_job = {}

    def submit(argv, *, idempotency_key):
        job_id = str(uuid.uuid5(uuid.NAMESPACE_OID, idempotency_key))
        jobs[job_id] = {'state': 'done'}
        results_by_job[job_id] = {
            'mode': 'hybrid', 'degraded': False, 'degraded_reason': None,
            'results': [{
                'source_id': SOURCE, 'chat_id': '-1009000', 'chat_title': current_title[0],
                'topic_id': '1', 'topic_title': 'Example topic',
                'message_id': '7', 'author': 'Example Author',
                'posted_at': '2020-01-02T12:00:00+03:00', 'score': 0.42,
                'text': 'fixture match',
            }],
        }
        argv_log.append(argv)
        return {'job_id': job_id}

    def worker_api(action, **kwargs):
        if action == 'source-overview':
            return {'documents': 1}
        if action == 'status':
            return jobs[kwargs['job_id']]
        return results_by_job[kwargs['job_id']]

    app.submit = submit
    app.worker_api = worker_api
    monkeypatch.setattr(broker, 'SEARCH_CACHE_VERSION', 1)
    old = app.handle('client', 'search', SOURCE, 'Example Station', '5')
    old_repeat = app.handle('client', 'search', SOURCE, 'Example Station', '5')
    assert old_repeat['request_id'] != old['request_id']
    assert old_repeat['results'][0]['chat_title'] == 'Старая группа'

    current_title[0] = 'Example Group'
    monkeypatch.setattr(broker, 'SEARCH_CACHE_VERSION', 2)
    current = app.handle('client', 'search', SOURCE, 'Example Station', '5')
    assert current['request_id'] != old['request_id']
    assert current['results'][0]['chat_title'] == 'Example Group'

    repeated = app.handle('client', 'search', SOURCE, 'Example Station', '5')
    assert repeated['request_id'] != current['request_id']
    assert repeated['results'][0]['chat_title'] == 'Example Group'
    assert app.db.execute("SELECT count(*) FROM requests WHERE operation='search'").fetchone()[0] == 4


def test_search_ignores_legacy_unversioned_completed_request(setup):
    app, _src, _jobs, _argv_log = setup
    query = 'Example Station'
    legacy_fingerprint = hashlib.sha256(json.dumps(
        {'source_id': SOURCE, 'query': query, 'limit': 5},
        sort_keys=True, ensure_ascii=False, separators=(',', ':'),
    ).encode()).hexdigest()
    legacy_request_id = str(uuid.uuid4())
    now = broker.timestamp()
    with app.db:
        app.db.execute(
            """INSERT INTO requests(id,owner,source,fingerprint,operation,argv,created,updated,state)
               VALUES(?,?,?,?,?,?,?,?,?)""",
            (legacy_request_id, 'client', SOURCE, legacy_fingerprint, 'search',
             json.dumps(['search', query, '--project', 'fixture', '--limit', '5',
                         '--source-kind', 'telegram', '--source-id', SOURCE, '--json']),
             now, now, 'done'),
        )

    app.worker_api = lambda action, **kwargs: (
        {'documents': 1} if action == 'source-overview' else
        {'state': 'done'} if action == 'status' else {
            'mode': 'hybrid', 'degraded': False, 'degraded_reason': None,
            'results': [{
                'source_id': SOURCE, 'chat_id': '-1009000',
                'chat_title': 'Example Group', 'topic_id': '1',
                'topic_title': 'Example topic', 'message_id': '7',
                'author': 'Example Author', 'posted_at': '2020-01-02T12:00:00+03:00',
                'score': 0.42, 'text': 'fixture match',
            }],
        }
    )
    result = app.handle('client', 'search', SOURCE, query, '5')
    assert result['request_id'] != legacy_request_id
    assert result['mode'] == 'hybrid' and result['degraded'] is False
    assert result['results'][0]['chat_title'] == 'Example Group'
    assert result['results'][0]['topic_title'] == 'Example topic'
    assert app.db.execute("SELECT count(*) FROM requests WHERE operation='search'").fetchone()[0] == 2


def test_search_fingerprint_scopes_source_project_query_limit_and_version(monkeypatch):
    monkeypatch.setattr(broker, 'SEARCH_CACHE_VERSION', 'build-a')
    baseline = broker.search_fingerprint(SOURCE, 'fixture', 'Example Station', 5)
    assert broker.search_fingerprint(SOURCE, 'fixture', 'Example Station', 1) != baseline
    assert broker.search_fingerprint(SOURCE, 'fixture', 'Sample Station', 5) != baseline
    assert broker.search_fingerprint(SOURCE, 'other', 'Example Station', 5) != baseline
    assert broker.search_fingerprint(SOURCE + ':other', 'fixture', 'Example Station', 5) != baseline
    assert broker.search_fingerprint(
        SOURCE, 'fixture', 'Example Station', 5, {},
    ) == baseline
    assert broker.search_fingerprint(
        SOURCE, 'fixture', 'Example Station', 5, {'document_status': 'proposal'},
    ) != baseline
    monkeypatch.setattr(broker, 'SEARCH_CACHE_VERSION', 'build-b')
    assert broker.search_fingerprint(SOURCE, 'fixture', 'Example Station', 5) != baseline


def test_retrying_search_revalidates_fingerprint_with_source_project(setup):
    app, _src, _jobs, argv_log = setup
    query = 'Example Station'
    fingerprint = broker.search_fingerprint(SOURCE, 'fixture', query, 5)
    request_id = str(uuid.uuid4())
    now = broker.timestamp()
    argv = ['search', query, '--project', 'fixture', '--limit', '5',
            '--source-kind', 'telegram', '--source-id', SOURCE, '--json']
    with app.db:
        app.db.execute(
            """INSERT INTO requests(id,owner,source,fingerprint,operation,argv,created,updated,state)
               VALUES(?,?,?,?,?,?,?,?,?)""",
            (request_id, 'client', SOURCE, fingerprint, 'search', json.dumps(argv),
             now, now, 'failed'),
        )
        app.db.execute(
            "INSERT INTO attempts(request_id,attempt,job_id,bound,state)"
            " VALUES(?,1,?,?,?)",
            (request_id, 'previous-search-job', now, 'failed'),
        )
    app.status = lambda _row: {
        'status': 'failed', 'retryable': True, 'attempt': 1,
    }
    retried = app.handle('client', 'retry', request_id)
    assert retried['request_id'] == request_id
    assert retried['attempt'] == 2
    assert argv_log[-1][0] == 'search'


def test_source_search_refuses_missing_topic_explicitly(setup):
    app, _src, _jobs, argv_log = setup
    app.worker_api = lambda action, **_kwargs: {'documents': 0} if action == 'source-overview' else {}
    with pytest.raises(broker.Refused, match='SOURCE_NOT_FOUND'):
        app.handle('client', 'search', SOURCE, 'query')
    assert not argv_log


@pytest.mark.parametrize(('source', 'query', 'limit'), [
    ('telegram:-100777:topic:1', 'query', None),
    (SOURCE, 'x' * (broker.SEARCH_MAX_QUERY_CHARS + 1), None),
    (SOURCE, 'query', '0'),
    (SOURCE, 'query', '101'),
    (SOURCE, 'query', '-1'),
    (SOURCE, 'query', '5x'),
    (SOURCE, 'query', '05'),
    (SOURCE, 'query', ' 5'),
    (SOURCE, 'query', '+5'),
    (SOURCE, 'query', 5),
])
def test_source_search_rejects_unallowlisted_or_unbounded_inputs(setup, source, query, limit):
    app, _src, _jobs, argv_log = setup
    args = (source, query) if limit is None else (source, query, limit)
    with pytest.raises(broker.Refused):
        app.handle('client', 'search', *args)
    assert not argv_log


@pytest.mark.parametrize('kind', ['hash', 'symlink', 'source', 'traversal'])
def test_invalid_input_leaves_no_staging_or_request(setup, kind):
    app, src, _, argv = setup
    source = SOURCE
    if kind == 'hash':
        (src / 'messages.jsonl').write_bytes(b'mismatch')
    elif kind == 'symlink':
        (src / 'manifest.json').unlink()
        (src / 'manifest.json').symlink_to(src / 'services.jsonl')
    elif kind == 'source':
        source = 'telegram:-100777:topic:1'
    else:
        source = '../private'
    expected = broker.Refused
    with pytest.raises(expected):
        app.handle('client', 'ingest', source)
    assert not argv
    assert not list((app.root / 'imports/.broker').iterdir())
    assert app.db.execute('SELECT count(*) FROM requests').fetchone()[0] == 0


@pytest.mark.parametrize('live_db', [False, True])
def test_completed_resume_supplies_synthetic_photos_and_preserves_large_files(
    tmp_path, monkeypatch, live_db, loopback_postgres_driver,
):
    chat_id = "-100" + f"{uuid.uuid4().int % 10**10:010d}"
    source_id = f"telegram:{chat_id}:topic:1"
    dsn = os.environ.get('KIBER_MEDIA_RESUME_TEST_DSN')
    if live_db and not dsn:
        pytest.skip('requires disposable PostgreSQL fixture DSN')
    if live_db:
        import psycopg

        from kiber_analyst import load
        from kiber_analyst.telegram_ingest import load_telegram_export

        monkeypatch.setattr(load, '_required_env', lambda path: {})
        monkeypatch.setattr(load, '_connect', lambda config: psycopg.connect(dsn))
    from kiber_analyst.telegram_ingest import prepare_export

    monkeypatch.setattr(broker, 'RESERVE', 0)
    root = tmp_path / 'imports'
    source = root / chat_id / '1'
    repair = tmp_path / 'export-repairs'
    for directory in (root, source.parent, source, repair):
        directory.mkdir(mode=0o700)
    def jsonl(items):
        return b''.join((json.dumps(row) + '\n').encode() for row in items)

    def put(path, data):
        path.write_bytes(data)
        path.chmod(0o600)

    date = '2020-01-01T00:00:00Z'
    payload = b'photo fixture'
    digest = hashlib.sha256(payload).hexdigest()
    records = {}
    messages = []
    for mid in range(1, 8):
        reason = 'unknown_size' if mid <= 5 else 'over_100_MiB'
        messages.append(dict(message_id=mid, topic_id=1, date=date, text=f'fixture {mid}',
                             media={'kind': 'photo', 'reason': reason, 'export_status': 'skipped'}))
        if mid <= 5:
            path = repair / str(mid) / 'fixture.jpg'
            path.parent.mkdir(mode=0o700)
            put(path, payload)
            records[str(mid)] = dict(path=f'media-resume/{mid}/fixture.jpg', size=len(payload),
                                     sha256=digest, export_status='downloaded')
    services = jsonl(dict(event_id=i, topic_id=1, date=date, type='unknown') for i in range(1, 4))
    msg = jsonl(messages)
    sh, mh = (hashlib.sha256(data).hexdigest() for data in (services, msg))
    meta = dict(topic_id=1, source_id=source_id, complete=True, scope_before=None)
    control = {
        'messages.jsonl': msg,
        'services.jsonl': services,
        'manifest.json': jsonl([dict(meta, chat_id=chat_id, export_version=1, message_count=7,
                                    messages_sha256=mh)]),
    }
    for name, data in control.items():
        put(source / name, data)
    put(source / 'services_manifest.json', jsonl([
        dict(meta, chat_id=int(chat_id), event_count=3, range_complete=True, services_sha256=sh),
    ]))
    hashes = {name: hashlib.sha256(data).hexdigest() for name, data in control.items()}
    checkpoint = jsonl([dict(inputs=hashes, records=records,
                             over_limit_message_ids=[6, 7])])
    def ingest(name):
        project_slug = ingest_project_slug
        return load_telegram_export(source, tmp_path / name, env_path=tmp_path / 'unused',
                                    project_slug=project_slug, root=root)

    ingest_project_slug = f"resume-fixture-{uuid.uuid4().hex[:10]}"

    assert prepare_export(source, tmp_path / 'baseline', root=root)[2] == 7
    (root / '.broker').mkdir(mode=0o700)
    (tmp_path / 'broker').mkdir(mode=0o700)
    submissions = {}
    def submit(argv, *, idempotency_key):
        job_id = str(uuid.uuid4())
        submissions[job_id] = argv
        return {'job_id': job_id}

    gateway = broker.Broker(tmp_path, {source_id: {'project': 'fixture', 'hashes': hashes}},
                            worker_api=lambda action, **payload: {'state': 'done'}, submit=submit)
    before = gateway.handle('client', 'ingest', source_id)
    original_stage = Path(submissions[before['job_id']][3])
    if live_db:
        initial = ingest('baseline-db')
        assert (initial['inserted'], initial['media_missing'], initial['service_events_inserted']) == (7, 7, 3)
    sfd = broker.os.open(repair, broker.os.O_RDONLY | broker.os.O_DIRECTORY)
    dfd = broker.os.open(source, broker.os.O_RDONLY | broker.os.O_DIRECTORY)
    try:
        receipts = broker.resumed_photos(checkpoint, hashes, messages)
        broker.publish_resume(sfd, dfd, checkpoint, receipts)
        broker.publish_resume(sfd, dfd, checkpoint, receipts)
    finally:
        broker.os.close(sfd)
        broker.os.close(dfd)
    after = gateway.handle('client', 'ingest', source_id)
    assert after['job_id'] != before['job_id']
    assert gateway.handle('client', 'ingest', source_id) == after
    assert len(submissions) == 2
    worker_stage = Path(submissions[after['job_id']][3])
    assert worker_stage != original_stage
    assert (original_stage / 'messages.jsonl').is_file()
    assert not (original_stage / 'media-resume').exists()
    assert (worker_stage / 'media-resume/status.json').is_file()
    media = gateway.handle('client', 'media-status', source_id)
    assert (media['total'], media['recovered'], media['missing'], media['over_100_MiB']) == (7, 5, 2, 2)
    assert media['missing_message_ids'] == [6, 7]
    assert all('path' not in key for key in media)
    overview = {'documents': 1, 'messages': 7, 'unique_messages': 7,
                'messages_with_media': 5, 'nonempty_messages': 7, 'service_events': 3, 'embeddings': 0}
    previous_worker_api = gateway.worker_api
    gateway.worker_api = lambda action, **kw: overview if action == 'source-overview' else previous_worker_api(action, **kw)
    integrity = gateway.handle('client', 'reindex', source_id)['integrity']
    assert integrity == {'media_sha256_verified': 5, 'messages_match': True,
                         'service_events_match': True, 'ingested_media_match': True}
    gateway.db.close()
    for name in ('first', 'repeat'):
        out, _, missing = prepare_export(worker_stage, tmp_path / name, root=root)
        normalized = out / 'normalized' / 'messages.jsonl'
        assert missing == 2
        assert sum(bool(json.loads(line)['media_path']) for line in normalized.read_bytes().splitlines()) == 5
    assert all((source / name).read_bytes() == data for name, data in control.items())
    assert not (source / 'media').exists()
    assert len(list((source / 'media-resume').glob('*/*.jpg'))) == 5
    assert (source / 'media-resume').stat().st_mode & 0o777 == 0o700
    assert (source / 'media-resume/1/fixture.jpg').stat().st_mode & 0o777 == 0o600

    if live_db:
        first = ingest('merged-db')
        repeat = ingest('repeat-db')
        for result, updated in ((first, 5), (repeat, 0)):
            assert result['inserted'] == 0
            assert result['updated'] == updated
            assert result['media_missing'] == 2
            assert result['service_events_skipped'] == 3
        with psycopg.connect(dsn) as conn:
            assert conn.execute(
                """SELECT count(*), count(DISTINCT s.external_ref)
                   FROM segments s
                   JOIN documents d ON d.id=s.document_id
                   JOIN sources so ON so.id=d.source_id
                   JOIN projects p ON p.id=so.project_id
                   WHERE p.slug=%s""",
                (ingest_project_slug,),
            ).fetchone() == (7, 7)
            assert conn.execute(
                """SELECT count(*)
                   FROM segments s
                   JOIN documents d ON d.id=s.document_id
                   JOIN sources so ON so.id=d.source_id
                   JOIN projects p ON p.id=so.project_id
                   WHERE p.slug=%s AND s.meta->>'media_path' LIKE 'media-resume/%%'""",
                (ingest_project_slug,),
            ).fetchone()[0] == 5
            assert conn.execute(
                """SELECT count(*)
                   FROM telegram_service_events events
                   JOIN sources so ON so.id=events.source_id
                   JOIN projects p ON p.id=so.project_id
                   WHERE p.slug=%s""",
                (ingest_project_slug,),
            ).fetchone()[0] == 3

        # Use the same persisted normalized input for both attempts, just as broker does.
        from importlib import import_module

        from kiber_analyst.routing import PermanentProviderError
        embed = import_module('kiber_analyst.embed')
        monkeypatch.setattr(embed, '_required_env', lambda path: {})
        monkeypatch.setattr(embed, '_connect', lambda config: psycopg.connect(dsn))
        monkeypatch.setattr(embed, 'BATCH_SIZE', 2)
        sent = []

        def first_provider(texts):
            if len(sent) == 4:
                raise PermanentProviderError('simulated 429', status_code=429, category='rate_limited')
            sent.extend(texts)
            return [[1.0] + [0.0] * 1535 for _ in texts], None

        args = (tmp_path / 'merged-db',)
        options = dict(project=ingest_project_slug, env_path=tmp_path / 'unused')
        with pytest.raises(PermanentProviderError):
            embed.embed_job(*args, embedding_call=first_provider, **options)
        with psycopg.connect(dsn) as conn:
            assert conn.execute(
                """SELECT count(*) FROM embeddings e
                   JOIN projects p ON p.id=e.project_id WHERE p.slug=%s""",
                (ingest_project_slug,),
            ).fetchone()[0] == 4

        def resume_provider(texts):
            assert not set(texts).intersection(sent)
            sent.extend(texts)
            return [[1.0] + [0.0] * 1535 for _ in texts], None

        completed = embed.embed_job(*args, embedding_call=resume_provider, **options)
        assert len(sent) == len(set(sent)) == completed['inserted'] == 7
        with psycopg.connect(dsn) as conn:
            assert conn.execute(
                """SELECT count(*), count(DISTINCT e.owner_id)
                   FROM embeddings e JOIN projects p ON p.id=e.project_id
                   WHERE p.slug=%s""",
                (ingest_project_slug,),
            ).fetchone() == (7, 7)
            assert conn.execute(
                """SELECT count(*) FROM runs r
                   JOIN projects p ON p.id=r.project_id
                   WHERE p.slug=%s AND r.kind='telegram_embed' AND r.status='done'""",
                (ingest_project_slug,),
            ).fetchone()[0] == 1


@pytest.mark.parametrize('damage', ['symlink', 'sha256'])
def test_publish_resume_rejects_unsafe_or_modified_files(tmp_path, monkeypatch, damage):
    monkeypatch.setattr(broker, 'RESERVE', 0)
    original = tmp_path / 'input'
    output = tmp_path / 'output'
    (original / '1').mkdir(mode=0o700, parents=True)
    output.mkdir(mode=0o700)
    photo = original / '1/photo.jpg'
    if damage == 'symlink':
        photo.symlink_to('/dev/null')
    else:
        photo.write_bytes(b'bad')
        photo.chmod(0o600)
    receipts = {1: {'path': 'media-resume/1/photo.jpg', 'size': 3,
                    'sha256': hashlib.sha256(b'old').hexdigest()}}
    source = os.open(original, os.O_RDONLY | os.O_DIRECTORY)
    target = os.open(output, os.O_RDONLY | os.O_DIRECTORY)
    try:
        with pytest.raises((OSError, broker.Refused)):
            broker.publish_resume(source, target, b'{}', receipts)
    finally:
        os.close(source)
        os.close(target)
    assert not list(output.iterdir())


def test_waiting_status_reports_safe_worker_detail(setup):
    app, _, jobs, _ = setup
    submission = app.handle('client', 'ingest', SOURCE)
    when = '2020-01-02T10:19:14+00:00'
    jobs[submission['job_id']].update(
        state='waiting_retry', next_run_at=when, updated_at=when,
        progress={'completed_batches': 2, 'internal_path': '/private'},
        last_provider_error={'http_code': 429, 'category': 'rate_limited',
                             'scopes': ['google:gemini_embed_2'], 'diagnostic': 'private'},
    )
    status = app.handle('client', 'job-status', submission['request_id'])
    assert status == {
        'status': 'waiting_retry', 'counts': {'completed_batches': 2}, 'error_code': None,
        'attempt': 1, 'last_error_code': 'HTTP_429', 'next_retry_at': when,
        'retryable': False, 'attempts_remaining': 2, 'completed_batches': 2,
        'retry_reason': 'quota', 'retry_after_seconds': None,
        'profile_scope': 'google:gemini_embed_2', 'created_at': status['created_at'],
        'updated_at': when,
    }


def test_failed_embed_429_retries_with_same_checkpoint_input(setup):
    app, _, jobs, argv = setup
    ing = app.handle('client', 'ingest', SOURCE)
    jobs[ing['job_id']]['state'] = 'done'
    emb = app.handle('client', 'embed', SOURCE)
    jobs[emb['job_id']].update(
        state='failed', progress={'completed_batches': 2},
        error={'category': 'retry_exhausted'},
        attempts={'items': [{'status': 'failed', 'category': 'rate_limited'}]},
        last_provider_error={'http_code': 429}, next_run_at=None,
    )
    status = app.handle('client', 'job-status', emb['request_id'])
    assert status['retryable'] and status['last_error_code'] == 'HTTP_429'
    assert status['completed_batches'] == 2
    retry = app.handle('client', 'embed', SOURCE)
    assert retry['request_id'] == emb['request_id'] and retry['job_id'] != emb['job_id']
    assert retry['attempt'] == 2 and argv[-1] == argv[-2]
    assert app.handle('client', 'embed', SOURCE) == retry
    assert app.handle('client', 'job-status', retry['request_id'])['completed_batches'] == 2


def test_control_plane_filters_and_audit_hide_other_owner(setup):
    app, _, jobs, _ = setup
    ours = app.handle('client', 'ingest', SOURCE)
    theirs = app.handle('other', 'ingest', SOURCE)
    jobs[ours['job_id']]['state'] = 'waiting_retry'
    assert [r['request_id'] for r in app.handle('client', 'job-list',
            f'source_id={SOURCE}', 'status=waiting_retry', 'owner=client')['jobs']] == [ours['request_id']]
    with pytest.raises(broker.Refused, match='OWNER_NOT_ALLOWED'):
        app.handle('client', 'job-list', 'owner=other')
    for command in ('job-logs', 'cancel'):
        with pytest.raises(broker.Refused, match='REQUEST_NOT_FOUND'):
            app.handle('client', command, theirs['request_id'])
    app.audit('client', 'job-status', [ours['request_id']], {'ok': True, 'body': 'secret'})
    app.audit('other', 'job-status', [theirs['request_id']], {'ok': True})
    audit = app.handle('client', 'audit-log')['events']
    assert len(audit) == 1 and audit[0]['job_id'] == ours['job_id']
    assert audit[0]['source_id'] == SOURCE and 'secret' not in json.dumps(audit)


def test_provider_health_exposes_counts_and_cooldowns_only(setup):
    import sqlite3
    app, _, _, _ = setup
    with sqlite3.connect(app.root / 'queue.db') as conn:
        conn.executescript("""
        CREATE TABLE attempts(profile, http_code, finished_at, diagnostic, job_id);
        CREATE TABLE interactive_attempts(profile, http_code, finished_at);
        CREATE TABLE routing_state(pool_name, cooldowns_json);
        """)
        conn.execute('INSERT INTO attempts VALUES(?,?,?,?,?)',
                     ('gemini_embed', 429, broker.timestamp(), 'Bearer PRIVATE', 'internal'))
        conn.execute('INSERT INTO attempts VALUES(?,?,?,?,?)',
                     ('gemini_embed', 502, broker.timestamp(), 'proxy PRIVATE', 'internal'))
        conn.execute('INSERT INTO routing_state VALUES(?,?)', ('gemini_embed', json.dumps({
            'gemini_embed': '2099-01-01T00:00:00+00:00', 'https://PRIVATE': '2099-01-01T00:00:00+00:00',
        })))
    from contextlib import closing
    from types import SimpleNamespace

    from kiber_analyst.queue_overview import health

    def connect():
        conn = sqlite3.connect(app.root / 'queue.db')
        conn.row_factory = sqlite3.Row
        return closing(conn)

    app.worker_api = lambda action: health(SimpleNamespace(connect=connect), providers_only=True)
    result = app.handle('client', 'provider-health')
    assert result['profiles'] == [{'profile': 'gemini_embed', 'http_429': 1, 'http_5xx': 1}]
    assert result['blocked_until']['gemini_embed'] == {'gemini_embed': '2099-01-01T00:00:00+00:00'}
    assert 'PRIVATE' not in json.dumps(result)


def test_renew_embed_is_explicit_owner_scoped_and_reuses_checkpoint(setup):
    app, _, jobs, argv = setup
    ing = app.handle('client', 'ingest', SOURCE)
    jobs[ing['job_id']]['state'] = 'done'
    first = app.handle('client', 'embed', SOURCE)
    request_id = first['request_id']
    current = first
    for attempt in range(1, 4):
        jobs[current['job_id']].update(
            state='failed', progress={'completed_batches': 2 if attempt == 1 else 0},
            error={'category': 'retry_exhausted'},
            attempts={'items': [{'status': 'failed', 'category': 'rate_limited'}]},
            last_provider_error={'http_code': 429},
        )
        if attempt < 3:
            with pytest.raises(broker.Refused, match='RENEW_EMBED_NOT_ALLOWED'):
                app.handle('client', 'renew-embed', request_id)
            current = app.handle('client', 'retry', request_id)
    old_job = current['job_id']
    assert app.handle('client', 'job-status', request_id)['attempts_remaining'] == 0
    with pytest.raises(broker.Refused, match='REQUEST_NOT_FOUND'):
        app.handle('other', 'renew-embed', request_id)
    with pytest.raises(broker.Refused, match='RETRY_LIMIT'):
        app.handle('client', 'retry', request_id)

    renewal = app.handle('client', 'renew-embed', request_id)
    assert renewal['request_id'] != request_id and renewal['job_id'] != old_job
    assert renewal['previous_job_id'] == old_job and renewal['renewal_reason'] == 'rate_limited'
    assert renewal['attempt'] == 1 and renewal['completed_batches'] == 2
    assert all(command == argv[-1] for command in argv[1:])
    assert app.handle('client', 'renew-embed', request_id) == renewal
    assert app.handle('client', 'embed', SOURCE)['request_id'] == renewal['request_id']
    assert len(argv) == 5
    assert app.handle('client', 'job-status', request_id)['attempt'] == 3
    assert app.handle('client', 'job-status', renewal['request_id'])['completed_batches'] == 2
    app.audit('client', 'renew-embed', [request_id], {'ok': True, **renewal})
    entry = app.handle('client', 'audit-log')['events'][0]
    assert (entry['previous_request_id'], entry['previous_job_id'], entry['job_id'], entry['renewal_reason']) == (
        request_id, old_job, renewal['job_id'], 'rate_limited',
    )

    jobs[renewal['job_id']].update(state='failed', error={'category': 'server_error'})
    assert app.handle('client', 'retry', renewal['request_id'])['attempt'] == 2
    assert argv[-1] == argv[-2]
