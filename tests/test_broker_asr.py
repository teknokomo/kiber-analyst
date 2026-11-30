from __future__ import annotations

import hashlib
import json
import os
import stat
import threading
import tracemalloc
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from kiber_analyst import broker
from kiber_analyst.jobqueue import JobsError

SOURCE = 'telegram:-1009000:topic:1'


def private_write(path: Path, data: bytes, mode: int = 0o600) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(path.parent, 0o700)
    path.write_bytes(data)
    path.chmod(mode)


@pytest.fixture
def asr_setup(tmp_path, monkeypatch):
    # Synthetic ASR tests exercise staging behavior, not the production disk reserve.
    monkeypatch.setattr(broker, 'RESERVE', 0)
    src = tmp_path / 'imports' / '-1009000' / '1'
    payloads = {message_id: f'voice-{message_id}'.encode() for message_id in range(1, 4)}
    payloads[4] = b'audio-4'
    messages_data = []
    for message_id, payload in payloads.items():
        media_type = 'voice_message' if message_id < 4 else 'audio_file'
        extension = 'ogg' if message_id < 4 else 'mp3'
        messages_data.append({
            'message_id': message_id,
            'topic_id': 1,
            'date': '2020-01-02T12:00:00+03:00',
            'text': '',
            'sender_name': 'Example Author',
            'chat_id': '-1009000',
            'media': {'type': media_type, 'path': f'media/{message_id}/audio.{extension}',
                      'size': len(payload), 'sha256': hashlib.sha256(payload).hexdigest()},
        })
    messages = ''.join(json.dumps(record) + '\n' for record in messages_data).encode()
    services = b''
    message_hash = hashlib.sha256(messages).hexdigest()
    service_hash = hashlib.sha256(services).hexdigest()
    manifest = json.dumps({
        'export_version': 1, 'complete': True, 'scope_before': None,
        'chat_id': '-1009000', 'topic_id': 1, 'source_id': SOURCE,
        'message_count': len(messages_data), 'messages_sha256': message_hash,
        'topic_title': 'Synthetic', 'chat_title': 'Test group',
    }, sort_keys=True).encode()
    service_manifest = json.dumps({
        'source_id': SOURCE, 'chat_id': -1009000, 'topic_id': 1,
        'complete': True, 'range_complete': True, 'scope_before': None,
        'errors': [], 'event_count': 0, 'services_sha256': service_hash,
    }, sort_keys=True).encode()
    files = {
        'messages.jsonl': messages,
        'services.jsonl': services,
        'manifest.json': manifest,
        'services_manifest.json': service_manifest,
    }
    for message_id, payload in payloads.items():
        extension = 'ogg' if message_id < 4 else 'mp3'
        files[f'media/{message_id}/audio.{extension}'] = payload
    for name, data in files.items():
        private_write(src / name, data)
    directories = [tmp_path, tmp_path / 'imports', tmp_path / 'imports' / '-1009000', src, src / 'media']
    directories.extend(src / 'media' / str(message_id) for message_id in payloads)
    for directory in directories:
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        directory.chmod(0o700)
    hashes = {name: hashlib.sha256(files[name]).hexdigest()
              for name in ('messages.jsonl', 'services.jsonl', 'manifest.json')}
    (tmp_path / 'broker').mkdir(mode=0o700)
    (tmp_path / 'imports/.broker').mkdir(mode=0o700)
    original = {name: (src / name).read_bytes() for name in files}
    jobs = {}
    argv_log = []

    def submit(argv, *, idempotency_key):
        job_id = str(uuid.uuid5(uuid.NAMESPACE_OID, idempotency_key))
        argv_log.append(argv)
        jobs.setdefault(job_id, {'state': 'queued', 'progress': {}})
        return {'job_id': job_id}

    overview = {
        'documents': 1, 'files_total': 4, 'files_done': 0, 'files_failed': 0,
        'files_skipped': 0, 'files_pending': 4, 'segments': 0, 'empty': 0,
        'last_error_code': None, 'completed_refs': [], 'failed_refs': [],
        'run_keys': [], 'revision': 'a' * 64,
    }

    def worker(action, **kwargs):
        if action == 'asr-source-overview':
            return overview.copy()
        job = jobs[kwargs['job_id']]
        if action == 'status':
            return job
        if action == 'result':
            return job
        raise AssertionError(action)

    app = broker.Broker(tmp_path, {SOURCE: {'project': 'sample-project', 'hashes': hashes,
                                           'asr_enabled': True}},
                        worker_api=worker, submit=submit,
                        authorized_projects={'sample-project'})
    yield app, src, jobs, argv_log, overview, original
    app.db.close()


def test_asr_command_stages_private_audio_and_is_idempotent(asr_setup):
    app, source_dir, jobs, argv_log, _overview, original = asr_setup
    result = app.handle('client', 'asr', SOURCE)
    assert result == app.handle('client', 'asr', SOURCE)
    assert len(argv_log) == 1
    argv = argv_log[0]
    assert argv[:2] == ['telegram', 'asr']
    assert '--load-results' in argv
    assert '--run-id' in argv
    assert argv.count('--external-ref') == 3
    first_ref = argv.index('--external-ref')
    assert {argv[index + 1] for index in range(first_ref, len(argv), 2)} == {
        f'tg:-1009000:{message_id}' for message_id in range(1, 4)
    }
    workspace = Path(argv[argv.index('--job') + 1])
    assert stat.S_IMODE(workspace.stat().st_mode) == 0o700
    assert stat.S_IMODE((workspace / 'normalized/messages.jsonl').stat().st_mode) == 0o600
    staged_audio = workspace / 'unpacked/media/1/audio.ogg'
    assert staged_audio.read_bytes() == b'voice-1'
    assert stat.S_IMODE(staged_audio.stat().st_mode) == 0o600
    assert {name: (source_dir / name).read_bytes() for name in original} == original

    overview = _overview
    overview.update(
        files_done=3,
        files_pending=1,
        completed_refs=[f'tg:-1009000:{message_id}' for message_id in range(1, 4)],
    )
    jobs[result['job_id']]['state'] = 'done'
    second = app.handle('client', 'asr', SOURCE)
    assert argv_log[-1].count('--external-ref') == 1
    assert argv_log[-1][argv_log[-1].index('--external-ref') + 1] == 'tg:-1009000:4'
    assert second['request_id'] != result['request_id']
    assert app.handle('client', 'asr', SOURCE) == second
    assert len(argv_log) == 2


def test_asr_status_returns_only_documented_safe_fields(asr_setup):
    app, _source, _jobs, _argv, overview, _original = asr_setup
    overview.update(files_total=4, files_done=2, files_failed=1,
                    files_skipped=1, segments=8, empty=1,
                    last_error_code='HTTP_413', private_path='/secret')
    result = app.handle('client', 'asr-status', SOURCE)
    assert result == {
        'files_total': 4, 'files_done': 2, 'files_failed': 1,
        'files_eligible': None, 'files_skipped': 1, 'files_pending': 4,
        'segments': 8, 'empty': 1,
        'embedding_segments_total': None, 'embedding_segments_done': None,
        'embedding_segments_pending': None,
        'last_error_code': 'HTTP_413',
    }


def _register_managed_telegram(app, source=SOURCE, project='sample-project'):
    app.authorized_projects.add(project)
    entry = app.sources[source]
    with app.db:
        app.db.execute(
            'INSERT INTO managed_sources(owner,source,project,provider,metadata,added) '
            'VALUES(?,?,?,?,?,?)',
            ('client', source, project, 'telegram',
             json.dumps({'hashes': entry['hashes']}), '2026-01-01T00:00:00+00:00'),
        )


def _rewrite_export_media_types(app, source_dir, replacements):
    rows = [json.loads(line) for line in (source_dir / 'messages.jsonl').read_text().splitlines()]
    for row in rows:
        media = row.get('media')
        if isinstance(media, dict) and row['message_id'] in replacements:
            media['type'] = replacements[row['message_id']]
    messages = ''.join(json.dumps(row) + '\n' for row in rows).encode()
    private_write(source_dir / 'messages.jsonl', messages)
    manifest = json.loads((source_dir / 'manifest.json').read_text())
    manifest['messages_sha256'] = hashlib.sha256(messages).hexdigest()
    manifest_bytes = json.dumps(manifest, sort_keys=True).encode()
    private_write(source_dir / 'manifest.json', manifest_bytes)
    app.sources[SOURCE]['hashes'].update({
        'messages.jsonl': hashlib.sha256(messages).hexdigest(),
        'manifest.json': hashlib.sha256(manifest_bytes).hexdigest(),
    })


def _register_group_export(app, root, project='sample-project'):
    source = 'telegram:-1009000:group'
    chat = '-1009000'
    export_dir = root / 'imports' / chat / 'group'
    payload = b'group voice sample'
    message = {
        'message_id': 1, 'topic_id': None, 'topic_id_status': 'not_applicable',
        'date': '2020-01-02T12:00:00+03:00', 'text': '',
        'sender_name': 'Example Author', 'chat_id': chat,
        'media': {
            'type': 'voice_message', 'path': 'media/1/audio.ogg',
            'size': len(payload), 'sha256': hashlib.sha256(payload).hexdigest(),
        },
    }
    messages = (json.dumps(message, separators=(',', ':')) + '\n').encode()
    services = b''
    manifest = json.dumps({
        'export_version': 1, 'complete': True, 'scope_before': None,
        'scope': 'chat', 'chat_id': chat, 'topic_id': None,
        'source_id': source, 'message_count': 1,
        'messages_sha256': hashlib.sha256(messages).hexdigest(),
        'max_file_bytes': 100 * 1024**2,
    }, sort_keys=True).encode()
    service_manifest = json.dumps({
        'source_id': source, 'chat_id': int(chat), 'topic_id': None,
        'scope': 'chat', 'complete': True, 'range_complete': True,
        'scope_before': None, 'errors': [], 'event_count': 0,
        'services_sha256': hashlib.sha256(services).hexdigest(),
    }, sort_keys=True).encode()
    files = {
        'messages.jsonl': messages, 'services.jsonl': services,
        'manifest.json': manifest, 'services_manifest.json': service_manifest,
        'media/1/audio.ogg': payload,
    }
    for name, data in files.items():
        private_write(export_dir / name, data)
    for directory in (root / 'imports', root / 'imports' / chat, export_dir,
                      export_dir / 'media', export_dir / 'media' / '1'):
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        directory.chmod(0o700)
    hashes = {name: hashlib.sha256(files[name]).hexdigest()
              for name in ('messages.jsonl', 'services.jsonl', 'manifest.json')}
    entry = {'project': project, 'asr_enabled': True, 'hashes': hashes}
    app.sources[source] = entry
    _register_managed_telegram(app, source=source, project=project)
    return source


def test_project_registered_telegram_supports_pilot_and_full_asr(asr_setup):
    app, _source, jobs, argv_log, _overview, _original = asr_setup
    _register_managed_telegram(app)

    pilot = app.handle('client', 'asr-pilot', SOURCE, 'sample-project', '2')
    assert pilot['phase'] == 'asr_pilot'
    assert pilot['project'] == 'sample-project'
    assert pilot['files_selected'] == 2
    assert app.db.execute(
        'SELECT operation FROM requests WHERE id=?', (pilot['request_id'],),
    ).fetchone()[0] == 'managed_asr_pilot'
    assert pilot == app.handle('client', 'asr-pilot', SOURCE, 'sample-project', '2')

    jobs[pilot['job_id']]['state'] = 'done'
    overview = _overview
    overview.update(
        files_done=3, completed_refs=[f'tg:-1009000:{message_id}' for message_id in range(1, 4)],
    )
    full = app.handle('client', 'asr', SOURCE, 'sample-project')
    assert full['phase'] == 'asr_full'
    assert full['files_selected'] == 1
    assert argv_log[-1].count('--external-ref') == 1
    assert argv_log[-1][argv_log[-1].index('--external-ref') + 1] == 'tg:-1009000:4'


def test_asr_pilot_selects_pending_audio_files_not_only_voice_messages(asr_setup):
    app, source_dir, _jobs, argv_log, _overview, _original = asr_setup
    _rewrite_export_media_types(app, source_dir, {1: 'audio', 2: 'audio', 3: 'audio'})
    _register_managed_telegram(app)

    pilot = app.handle('client', 'asr-pilot', SOURCE, 'sample-project', '1')

    assert pilot['phase'] == 'asr_pilot'
    assert pilot['files_selected'] == 1
    assert argv_log[-1][argv_log[-1].index('--external-ref') + 1] == 'tg:-1009000:1'


def test_asr_pilot_reports_no_work_with_a_specific_reason(asr_setup):
    app, source_dir, _jobs, argv_log, overview, _original = asr_setup
    _rewrite_export_media_types(
        app, source_dir, {1: 'photo', 2: 'photo', 3: 'photo', 4: 'photo'},
    )
    _register_managed_telegram(app)
    overview.update(files_total=0, files_eligible=0, files_pending=0)

    result = app.handle('client', 'asr-pilot', SOURCE, 'sample-project', '1')

    assert result['status'] == 'not_started'
    assert result['reason_code'] == 'ASR_NO_ELIGIBLE_FILES'
    assert result['files_selected'] == 0
    assert argv_log == []
    assert app.db.execute(
        "SELECT count(*) FROM requests WHERE operation LIKE '%asr_pilot'",
    ).fetchone()[0] == 0


def test_asr_pilot_does_not_report_success_when_no_pending_files_remain(asr_setup):
    app, _source_dir, _jobs, argv_log, overview, _original = asr_setup
    _register_managed_telegram(app)
    overview.update(
        files_done=4, files_pending=0,
        completed_refs=[f'tg:-1009000:{message_id}' for message_id in range(1, 5)],
    )

    result = app.handle('client', 'asr-pilot', SOURCE, 'sample-project', '1')

    assert result['status'] == 'not_started'
    assert result['reason_code'] == 'ASR_NO_PENDING_FILES'
    assert result['files_selected'] == 0
    assert argv_log == []


def test_static_and_managed_asr_share_one_active_source_slot(asr_setup):
    app, _source, _jobs, argv_log, _overview, _original = asr_setup
    _register_managed_telegram(app)
    static = app.handle('client', 'asr', SOURCE)

    with pytest.raises(broker.Refused, match='ASR_ACTIVE'):
        app.handle('client', 'asr-pilot', SOURCE, 'sample-project')
    assert len(argv_log) == 1
    assert static['job_id']


def test_concurrent_static_and_managed_owners_submit_one_asr_job(asr_setup, monkeypatch):
    app, _source, _jobs, argv_log, _overview, _original = asr_setup
    _register_managed_telegram(app, project='sample-project')
    with app.db:
        app.db.execute(
            'INSERT INTO managed_sources(owner,source,project,provider,metadata,added) '
            'VALUES(?,?,?,?,?,?)',
            ('second-owner', SOURCE, 'sample-project', 'telegram',
             json.dumps({'hashes': app.sources[SOURCE]['hashes']}),
             '2026-01-01T00:00:00+00:00'),
        )
    gate = threading.Barrier(2)
    original_worker = app.worker_api

    def synchronized_worker(action, **kwargs):
        result = original_worker(action, **kwargs)
        if action == 'asr-source-overview':
            gate.wait(timeout=10)
        return result

    outcomes = []
    outcome_lock = threading.Lock()

    def launch(owner, managed):
        instance = broker.Broker(
            app.root, app.sources, worker_api=synchronized_worker, submit=app.submit,
            authorized_projects={'sample-project'},
        )
        try:
            try:
                result = (instance.handle(owner, 'asr', SOURCE, 'sample-project') if managed
                          else instance.handle(owner, 'asr', SOURCE))
                outcome = ('accepted', result)
            except broker.Refused as exc:
                outcome = ('refused', str(exc))
            with outcome_lock:
                outcomes.append(outcome)
        finally:
            instance.db.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(launch, 'client', False)
        second = pool.submit(launch, 'second-owner', True)
        first.result(timeout=30)
        second.result(timeout=30)

    assert [kind for kind, _value in outcomes].count('accepted') == 1
    assert [value for kind, value in outcomes if kind == 'refused'] == ['ASR_ACTIVE']
    assert len(argv_log) == 1
    assert app.db.execute(
        'SELECT count(*) FROM asr_operation_slots WHERE project=? AND source=?',
        ('sample-project', SOURCE),
    ).fetchone()[0] == 1


def test_concurrent_static_and_managed_owners_submit_one_asr_embedding(asr_setup):
    app, _source, _jobs, argv_log, overview, _original = asr_setup
    _register_managed_telegram(app)
    with app.db:
        app.db.execute(
            'INSERT INTO managed_sources(owner,source,project,provider,metadata,added) '
            'VALUES(?,?,?,?,?,?)',
            ('second-owner', SOURCE, 'sample-project', 'telegram',
             json.dumps({'hashes': app.sources[SOURCE]['hashes']}),
             '2026-01-01T00:00:00+00:00'),
        )
    overview.update(
        files_done=4, files_pending=0, files_failed=0,
        completed_refs=[f'tg:-1009000:{message_id}' for message_id in range(1, 5)],
        embedding_segments_total=4, embedding_segments_done=1,
        embedding_segments_pending=3,
    )
    gate = threading.Barrier(2)
    original_worker = app.worker_api

    def synchronized_worker(action, **kwargs):
        result = original_worker(action, **kwargs)
        if action == 'asr-source-overview':
            gate.wait(timeout=10)
        return result

    outcomes = []
    outcome_lock = threading.Lock()

    def launch(owner, managed):
        instance = broker.Broker(
            app.root, app.sources, worker_api=synchronized_worker, submit=app.submit,
            authorized_projects={'sample-project'},
        )
        try:
            try:
                result = (instance.handle('second-owner', 'embed-asr', SOURCE,
                                          'sample-project') if managed
                          else instance.handle(owner, 'embed-asr', SOURCE))
                outcome = ('accepted', result)
            except broker.Refused as exc:
                outcome = ('refused', str(exc))
            with outcome_lock:
                outcomes.append(outcome)
        finally:
            instance.db.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(launch, 'client', False)
        second = pool.submit(launch, 'second-owner', True)
        first.result(timeout=30)
        second.result(timeout=30)

    assert [kind for kind, _value in outcomes].count('accepted') == 1
    assert [value for kind, value in outcomes if kind == 'refused'] == ['ASR_ACTIVE']
    assert len(argv_log) == 1
    assert app.db.execute(
        'SELECT count(*) FROM asr_operation_slots WHERE project=? AND source=?',
        ('sample-project', SOURCE),
    ).fetchone()[0] == 1


def test_transcription_and_asr_embedding_share_one_active_source_slot(asr_setup):
    app, _source, jobs, argv_log, overview, _original = asr_setup
    _register_managed_telegram(app, project='sample-project')

    transcription = app.handle('client', 'asr-pilot', SOURCE, 'sample-project', '2')
    assert app._active_asr_request(SOURCE, 'sample-project', 'transcription') is not None
    with pytest.raises(broker.Refused, match='ASR_ACTIVE'):
        app.handle('client', 'embed-asr', SOURCE, 'sample-project')
    with pytest.raises(broker.Refused, match='ASR_ACTIVE'):
        app.handle('client', 'asr', SOURCE, 'sample-project')

    jobs[transcription['job_id']]['state'] = 'done'
    overview.update(
        files_done=4, files_pending=0, files_failed=0,
        completed_refs=[f'tg:-1009000:{message_id}' for message_id in range(1, 5)],
        embedding_segments_total=4, embedding_segments_done=0,
        embedding_segments_pending=4,
    )
    app.handle('client', 'job-status', transcription['request_id'])
    embedding = app.handle('client', 'embed-asr', SOURCE, 'sample-project')

    # A newly pending audio item must not start transcription while the
    # transcript-embedding job owns the same project/source slot.
    overview.update(
        files_done=3, files_pending=1,
        completed_refs=[f'tg:-1009000:{message_id}' for message_id in range(1, 4)],
    )
    with pytest.raises(broker.Refused, match='ASR_ACTIVE'):
        app.handle('client', 'asr', SOURCE, 'sample-project')

    assert len(argv_log) == 2
    assert app.db.execute(
        'SELECT count(*) FROM asr_operation_slots WHERE project=? AND source=?',
        ('sample-project', SOURCE),
    ).fetchone()[0] == 1
    assert embedding['job_id'] != transcription['job_id']


def test_independent_asr_sources_and_projects_can_run_concurrently(asr_setup):
    app, _source, _jobs, argv_log, _overview, _original = asr_setup
    second_project = 'second-project'
    second_source = _register_group_export(app, app.root, project=second_project)
    app.authorized_projects.add(second_project)
    gate = threading.Barrier(2)
    original_worker = app.worker_api

    def synchronized_worker(action, **kwargs):
        result = original_worker(action, **kwargs)
        if action == 'asr-source-overview':
            gate.wait(timeout=10)
        return result

    def launch(source_id, project=None):
        instance = broker.Broker(
            app.root, app.sources, worker_api=synchronized_worker, submit=app.submit,
            authorized_projects={'sample-project', second_project},
        )
        try:
            return (instance.handle('client', 'asr', source_id, project)
                    if project is not None else instance.handle('client', 'asr', source_id))
        finally:
            instance.db.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(launch, SOURCE)
        second = pool.submit(launch, second_source, second_project)
        first_result = first.result(timeout=30)
        second_result = second.result(timeout=30)

    assert first_result['request_id'] != second_result['request_id']
    assert first_result['job_id'] != second_result['job_id']
    assert len(argv_log) == 2


def test_managed_asr_status_reports_embedding_backlog(asr_setup):
    app, _source, _jobs, _argv, overview, _original = asr_setup
    _register_managed_telegram(app)
    overview.update(
        files_total=4, files_eligible=3, files_done=2, files_failed=0,
        files_skipped=1, files_pending=1, segments=12, empty=2,
        embedding_segments_total=10, embedding_segments_done=7,
        embedding_segments_pending=3, last_error_code=None,
        private_path='/must/not/escape',
    )

    result = app.handle('client', 'asr-status', SOURCE, 'sample-project')

    assert result == {
        'files_total': 4, 'files_eligible': 3, 'files_done': 2,
        'files_failed': 0, 'files_skipped': 1, 'files_pending': 1,
        'segments': 12, 'empty': 2,
        'embedding_segments_total': 10, 'embedding_segments_done': 7,
        'embedding_segments_pending': 3, 'last_error_code': None,
    }


def test_managed_asr_retry_rechecks_project_and_source_registration(asr_setup):
    app, _source, jobs, argv_log, _overview, _original = asr_setup
    _register_managed_telegram(app)
    first = app.handle('client', 'asr-pilot', SOURCE, 'sample-project')
    jobs[first['job_id']].update(
        state='failed', error={'category': 'rate_limited'},
        last_provider_error={'http_code': 429, 'category': 'rate_limited'},
    )

    app.authorized_projects.remove('sample-project')
    with pytest.raises(broker.Refused, match='PROJECT_NOT_ALLOWED'):
        app.handle('client', 'retry', first['request_id'])
    assert len(argv_log) == 1
    app.authorized_projects.add('sample-project')
    with app.db:
        app.db.execute(
            'DELETE FROM managed_sources WHERE owner=? AND source=? AND project=?',
            ('client', SOURCE, 'sample-project'),
        )
    with pytest.raises(broker.Refused, match='SOURCE_NOT_REGISTERED'):
        app.handle('client', 'retry', first['request_id'])
    assert len(argv_log) == 1


def test_static_active_asr_retry_rechecks_enabled_flag(asr_setup):
    app, _source, jobs, argv_log, _overview, _original = asr_setup
    active = app.handle('client', 'asr', SOURCE)
    app.sources[SOURCE]['asr_enabled'] = False

    with pytest.raises(broker.Refused, match='ASR_NOT_ENABLED'):
        app.handle('client', 'retry', active['request_id'])

    assert len(argv_log) == 1
    assert jobs[active['job_id']]['state'] == 'queued'


def test_static_asr_cancel_rechecks_enabled_flag_before_worker_call(asr_setup):
    app, _source, jobs, _argv_log, _overview, _original = asr_setup
    active = app.handle('client', 'asr', SOURCE)
    app.sources[SOURCE]['asr_enabled'] = False
    worker_calls = []
    original_worker = app.worker_api

    def tracked_worker(action, **kwargs):
        worker_calls.append((action, kwargs))
        return original_worker(action, **kwargs)

    app.worker_api = tracked_worker
    with pytest.raises(broker.Refused, match='ASR_NOT_ENABLED'):
        app.handle('client', 'cancel', active['request_id'])

    assert worker_calls == []
    assert jobs[active['job_id']]['state'] == 'queued'


def test_managed_asr_status_and_cancel_recheck_revoked_project(asr_setup):
    app, _source, _jobs, argv_log, _overview, _original = asr_setup
    _register_managed_telegram(app)
    first = app.handle('client', 'asr-pilot', SOURCE, 'sample-project')
    app.authorized_projects.remove('sample-project')

    with pytest.raises(broker.Refused, match='PROJECT_NOT_ALLOWED'):
        app.handle('client', 'job-status', first['request_id'])
    with pytest.raises(broker.Refused, match='PROJECT_NOT_ALLOWED'):
        app.handle('client', 'cancel', first['request_id'])
    assert len(argv_log) == 1


def test_managed_asr_embed_requires_completed_asr_and_uses_separate_job(asr_setup):
    app, _source, jobs, argv_log, overview, _original = asr_setup
    _register_managed_telegram(app)
    overview.update(
        files_done=3, files_pending=0, files_failed=0,
        completed_refs=[f'tg:-1009000:{message_id}' for message_id in range(1, 4)],
        embedding_segments_total=10, embedding_segments_done=7,
        embedding_segments_pending=3,
    )

    result = app.handle('client', 'embed-asr', SOURCE, 'sample-project')

    assert argv_log[-1] == [
        'asr', 'embed', '--all-runs', '--project', 'sample-project',
        '--source-id', SOURCE,
    ]
    assert app.db.execute(
        'SELECT operation FROM requests WHERE id=?', (result['request_id'],),
    ).fetchone()[0] == 'managed_asr_embed'
    assert jobs[result['job_id']]['state'] == 'queued'


def test_managed_asr_rejects_foreign_project_and_supports_registered_group(asr_setup):
    app, _source, _jobs, argv_log, _overview, _original = asr_setup
    _register_managed_telegram(app)
    with pytest.raises(broker.Refused, match='PROJECT_NOT_ALLOWED'):
        app.handle('client', 'asr-pilot', SOURCE, 'other-project')
    group_source = _register_group_export(app, app.root)

    pilot = app.handle('client', 'asr-pilot', group_source, 'sample-project')

    assert pilot['phase'] == 'asr_pilot'
    assert pilot['files_selected'] == 1
    assert argv_log[-1][argv_log[-1].index('--external-ref') + 1] == 'tg:-1009000:1'
    assert Path(argv_log[-1][argv_log[-1].index('--job') + 1]).parent.name == 'group'


def test_asr_retry_after_transient_error_reuses_same_run_and_selection(asr_setup):
    app, _source, jobs, argv_log, _overview, _original = asr_setup
    first = app.handle('client', 'asr', SOURCE)
    jobs[first['job_id']].update(
        state='failed', error={'category': 'rate_limited'},
        last_provider_error={'http_code': 429, 'category': 'rate_limited'},
    )
    status = app.handle('client', 'job-status', first['request_id'])
    assert status['retryable'] is True

    retried = app.handle('client', 'retry', first['request_id'])

    assert retried['request_id'] == first['request_id']
    assert retried['attempt'] == 2
    assert retried['job_id'] != first['job_id']
    assert len(argv_log) == 2
    assert argv_log[0] == argv_log[1]
    assert argv_log[0][argv_log[0].index('--run-id') + 1].startswith('ka-')


def test_late_old_asr_status_does_not_release_retry_slot(asr_setup):
    app, _source, jobs, argv_log, _overview, _original = asr_setup
    first = app.handle('client', 'asr', SOURCE)
    jobs[first['job_id']].update(
        state='failed', error={'category': 'rate_limited'},
        last_provider_error={'http_code': 429, 'category': 'rate_limited'},
    )
    entered = threading.Event()
    release = threading.Event()
    original_worker = app.worker_api

    def delayed_worker(action, **kwargs):
        result = original_worker(action, **kwargs)
        if action == 'status' and kwargs.get('job_id') == first['job_id']:
            entered.set()
            assert release.wait(10)
            return {'state': 'running', 'progress': {}}
        return result

    def poll_old_attempt():
        poller = broker.Broker(
            app.root, app.sources, worker_api=delayed_worker, submit=app.submit,
            authorized_projects={'sample-project'},
        )
        try:
            return poller.handle('client', 'job-status', first['request_id'])
        finally:
            poller.db.close()

    with ThreadPoolExecutor(max_workers=1) as pool:
        old_poll = pool.submit(poll_old_attempt)
        if not entered.wait(5):
            old_poll.result(timeout=0)
            pytest.fail('old status poll did not reach the worker')
        retried = app.handle('client', 'retry', first['request_id'])
        assert retried['attempt'] == 2
        jobs[retried['job_id']]['state'] = 'queued'
        release.set()
        result = old_poll.result(timeout=10)

    assert result['attempt'] == 2
    assert result['status'] == 'queued'
    assert app.db.execute(
        'SELECT state FROM attempts WHERE request_id=? AND attempt=1',
        (first['request_id'],),
    ).fetchone()['state'] == 'failed'
    slot = app.db.execute(
        'SELECT request_id FROM asr_operation_slots WHERE project=? AND source=?',
        ('sample-project', SOURCE),
    ).fetchone()
    assert slot['request_id'] == first['request_id']
    _register_managed_telegram(app)
    with app.db:
        app.db.execute(
            'INSERT INTO managed_sources(owner,source,project,provider,metadata,added) '
            'VALUES(?,?,?,?,?,?)',
            ('second-owner', SOURCE, 'sample-project', 'telegram',
             json.dumps({'hashes': app.sources[SOURCE]['hashes']}),
             '2026-01-01T00:00:00+00:00'),
        )
    with pytest.raises(broker.Refused, match='ASR_ACTIVE'):
        app.handle('second-owner', 'asr-pilot', SOURCE, 'sample-project', '1')
    assert len(argv_log) == 2


def test_late_running_status_cannot_overwrite_confirmed_asr_cancellation(asr_setup):
    app, _source, jobs, argv_log, _overview, _original = asr_setup
    first = app.handle('client', 'asr', SOURCE)
    original_fingerprint = app.row('client', first['request_id'])['fingerprint']
    poll_entered = threading.Event()
    release_poll = threading.Event()

    def worker_api(action, **kwargs):
        job = jobs[kwargs['job_id']]
        if action == 'status':
            return {'state': 'running', 'progress': {}}
        if action == 'result':
            return job
        if action == 'cancel':
            job['state'] = 'cancelled'
            return {'state': 'cancelled', 'cancel_requested': True}
        raise AssertionError(action)

    def delayed_worker(action, **kwargs):
        if action == 'status' and kwargs.get('job_id') == first['job_id']:
            poll_entered.set()
            assert release_poll.wait(10)
            # This is the status response already in flight when cancellation
            # was confirmed by the other broker connection.
            return {'state': 'running', 'progress': {}}
        return worker_api(action, **kwargs)

    def poll_cancelled_request():
        poller = broker.Broker(
            app.root, app.sources, worker_api=delayed_worker, submit=app.submit,
            authorized_projects={'sample-project'},
        )
        try:
            return poller.handle('client', 'job-status', first['request_id'])
        finally:
            poller.db.close()

    app.worker_api = worker_api
    with ThreadPoolExecutor(max_workers=1) as pool:
        late_poll = pool.submit(poll_cancelled_request)
        assert poll_entered.wait(5), 'running status poll did not reach the worker'
        cancelled = app.handle('client', 'cancel', first['request_id'])
        assert cancelled['status'] == 'cancelled'
        release_poll.set()
        late_result = late_poll.result(timeout=10)

    request = app.row('client', first['request_id'])
    attempt = app.db.execute(
        'SELECT state FROM attempts WHERE request_id=? AND attempt=1',
        (first['request_id'],),
    ).fetchone()
    assert late_result['status'] == request['state'] == attempt['state'] == 'cancelled'
    assert request['fingerprint'] != original_fingerprint  # cancellation tombstone
    assert app.db.execute(
        'SELECT 1 FROM asr_operation_slots WHERE project=? AND source=?',
        ('sample-project', SOURCE),
    ).fetchone() is None
    with pytest.raises(broker.Refused, match='RETRY_NOT_ALLOWED'):
        app.handle('client', 'retry', first['request_id'])
    assert len(argv_log) == 1


def test_concurrent_asr_retries_create_only_one_next_attempt(asr_setup):
    app, _source, jobs, argv_log, _overview, _original = asr_setup
    first = app.handle('client', 'asr', SOURCE)
    jobs[first['job_id']].update(
        state='failed', error={'category': 'rate_limited'},
        last_provider_error={'http_code': 429, 'category': 'rate_limited'},
    )
    barrier = threading.Barrier(2)
    original_worker = app.worker_api

    def synchronized_worker(action, **kwargs):
        result = original_worker(action, **kwargs)
        if action == 'status' and kwargs.get('job_id') == first['job_id']:
            barrier.wait(timeout=10)
        return result

    def retry():
        instance = broker.Broker(
            app.root, app.sources, worker_api=synchronized_worker, submit=app.submit,
            authorized_projects={'sample-project'},
        )
        try:
            return instance.handle('client', 'retry', first['request_id'])
        finally:
            instance.db.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        one_future = pool.submit(retry)
        two_future = pool.submit(retry)
        one = one_future.result(timeout=30)
        two = two_future.result(timeout=30)

    assert one['attempt'] == two['attempt'] == 2
    assert one['job_id'] == two['job_id']
    assert len(argv_log) == 2
    assert app.db.execute(
        'SELECT count(*) FROM attempts WHERE request_id=?', (first['request_id'],),
    ).fetchone()[0] == 2
    assert app.db.execute(
        'SELECT count(*) FROM asr_operation_slots WHERE project=? AND source=?',
        ('sample-project', SOURCE),
    ).fetchone()[0] == 1


def test_late_bound_cancel_reply_cannot_release_retry_attempt_slot(asr_setup):
    app, _source, jobs, _argv_log, _overview, _original = asr_setup
    first = app.handle('client', 'asr', SOURCE)
    entered_cancel = threading.Event()
    release_cancel = threading.Event()
    status_calls = 0
    original_worker = app.worker_api

    def worker_api(action, **kwargs):
        nonlocal status_calls
        if action == 'status' and kwargs.get('job_id') == first['job_id']:
            status_calls += 1
            if status_calls == 1:
                return {'state': 'queued', 'progress': {}}
            return {
                'state': 'failed', 'progress': {},
                'last_provider_error': {'http_code': 429, 'category': 'rate_limited'},
            }
        if action == 'result' and kwargs.get('job_id') == first['job_id']:
            return {'state': 'failed', 'error': {'category': 'rate_limited'}}
        if action == 'cancel' and kwargs.get('job_id') == first['job_id']:
            entered_cancel.set()
            assert release_cancel.wait(10)
            return {'state': 'failed', 'cancel_requested': True}
        return original_worker(action, **kwargs)

    app.worker_api = worker_api

    def cancel_from_separate_broker():
        canceler = broker.Broker(
            app.root, app.sources, worker_api=worker_api, submit=app.submit,
            authorized_projects={'sample-project'},
        )
        try:
            return canceler.handle('client', 'cancel', first['request_id'])
        finally:
            canceler.db.close()

    with ThreadPoolExecutor(max_workers=1) as pool:
        cancel = pool.submit(cancel_from_separate_broker)
        if not entered_cancel.wait(5):
            cancel.result(timeout=1)
            pytest.fail('cancel did not reach worker')
        retried = app.handle('client', 'retry', first['request_id'])
        assert retried['attempt'] == 2
        jobs[retried['job_id']]['state'] = 'queued'
        release_cancel.set()
        with pytest.raises(broker.Refused, match='CANCEL_UNCONFIRMED'):
            cancel.result(timeout=10)

    current = app.row('client', first['request_id'])
    assert current['attempt'] == 2
    assert current['state'] == 'queued'
    slot = app.db.execute(
        'SELECT request_id FROM asr_operation_slots WHERE project=? AND source=?',
        ('sample-project', SOURCE),
    ).fetchone()
    assert slot['request_id'] == first['request_id']
    assert app.db.execute(
        'SELECT job_id FROM attempts WHERE request_id=? AND attempt=2',
        (first['request_id'],),
    ).fetchone()['job_id'] == retried['job_id']


def test_embed_asr_request_identity_changes_with_embedding_model(asr_setup, monkeypatch):
    app, _source, jobs, argv_log, overview, _original = asr_setup
    overview.update(
        files_done=4, files_pending=0, files_failed=0,
        completed_refs=[f'tg:-1009000:{message_id}' for message_id in range(1, 5)],
        embedding_segments_total=4, embedding_segments_done=0,
        embedding_segments_pending=4,
    )
    old = app.handle('client', 'embed-asr', SOURCE)
    jobs[old['job_id']].update(
        state='failed', error={'category': 'rate_limited'},
        last_provider_error={'http_code': 429, 'category': 'rate_limited'},
    )
    assert app.handle('client', 'job-status', old['request_id'])['status'] == 'failed'

    monkeypatch.setattr(broker, 'MODEL_KEY', 'gemini-embedding-next:1536')
    new = app.handle('client', 'embed-asr', SOURCE)

    assert new['request_id'] != old['request_id']
    assert new['job_id'] != old['job_id']
    assert len(argv_log) == 2
    assert app.db.execute(
        'SELECT count(*) FROM asr_operation_slots WHERE project=? AND source=?',
        ('sample-project', SOURCE),
    ).fetchone()[0] == 1


def _asr_embed_fingerprint(app, *, managed: bool, legacy: bool) -> str:
    project = 'sample-project' if managed else None
    entry, source_fingerprint, *_scope = app._asr_source_scope('client', SOURCE, project)
    payload = {
        'source_id': SOURCE,
        'source_fingerprint': source_fingerprint,
        'asr_revision': app.asr_overview(SOURCE, entry['project']).get('revision'),
        'project': entry['project'],
    }
    if not legacy:
        payload['embedding_model'] = broker.MODEL_KEY
    if managed:
        payload['scope'] = 'managed'
    return hashlib.sha256(json.dumps(
        payload, sort_keys=True, separators=(',', ':'),
    ).encode()).hexdigest()


@pytest.mark.parametrize(('managed', 'legacy'), [
    (False, False), (False, True), (True, False), (True, True),
])
def test_asr_embed_retry_accepts_current_and_legacy_fingerprints(
    asr_setup, managed, legacy,
):
    app, _source, jobs, argv_log, overview, _original = asr_setup
    if managed:
        _register_managed_telegram(app)
    overview.update(
        files_done=4, files_pending=0, files_failed=0,
        completed_refs=[f'tg:-1009000:{message_id}' for message_id in range(1, 5)],
        embedding_segments_total=4, embedding_segments_done=0,
        embedding_segments_pending=4,
    )
    first = (app.handle('client', 'embed-asr', SOURCE, 'sample-project') if managed
             else app.handle('client', 'embed-asr', SOURCE))
    if not legacy:
        assert app.row('client', first['request_id'])['fingerprint'] == (
            _asr_embed_fingerprint(app, managed=managed, legacy=False)
        )
    if legacy:
        legacy_fingerprint = _asr_embed_fingerprint(app, managed=managed, legacy=True)
        with app.db:
            app.db.execute(
                'UPDATE requests SET fingerprint=? WHERE id=?',
                (legacy_fingerprint, first['request_id']),
            )
            app.db.execute(
                'UPDATE asr_operation_slots SET fingerprint=? WHERE request_id=?',
                (legacy_fingerprint, first['request_id']),
            )
    jobs[first['job_id']].update(
        state='failed', error={'category': 'rate_limited'},
        last_provider_error={'http_code': 429, 'category': 'rate_limited'},
    )
    assert app.handle('client', 'job-status', first['request_id'])['retryable'] is True

    retried = app.handle('client', 'retry', first['request_id'])

    assert retried['request_id'] == first['request_id']
    assert retried['attempt'] == 2
    assert retried['job_id'] != first['job_id']
    assert len(argv_log) == 2
    assert argv_log[1] == argv_log[0]
    bound = app.db.execute(
        'SELECT job_id FROM attempts WHERE request_id=? AND attempt=2',
        (first['request_id'],),
    ).fetchone()
    assert bound['job_id'] == retried['job_id']
    assert app.db.execute(
        'SELECT count(*) FROM asr_operation_slots WHERE project=? AND source=?',
        ('sample-project', SOURCE),
    ).fetchone()[0] == 1


def test_legacy_static_asr_embed_retry_keeps_static_scope_after_managed_registration(asr_setup):
    app, _source, jobs, argv_log, overview, _original = asr_setup
    overview.update(
        files_done=4, files_pending=0, files_failed=0,
        completed_refs=[f'tg:-1009000:{message_id}' for message_id in range(1, 5)],
        embedding_segments_total=4, embedding_segments_done=0,
        embedding_segments_pending=4,
    )
    first = app.handle('client', 'embed-asr', SOURCE)
    old_fingerprint = _asr_embed_fingerprint(app, managed=False, legacy=True)
    with app.db:
        app.db.execute(
            'UPDATE requests SET fingerprint=? WHERE id=?',
            (old_fingerprint, first['request_id']),
        )
        app.db.execute(
            'UPDATE asr_operation_slots SET fingerprint=? WHERE request_id=?',
            (old_fingerprint, first['request_id']),
        )
    jobs[first['job_id']].update(
        state='failed', error={'category': 'rate_limited'},
        last_provider_error={'http_code': 429, 'category': 'rate_limited'},
    )
    app.handle('client', 'job-status', first['request_id'])
    _register_managed_telegram(app)

    retried = app.handle('client', 'retry', first['request_id'])

    assert retried['attempt'] == 2
    assert app.row('client', first['request_id'])['operation'] == 'asr_embed'
    assert argv_log[0] == argv_log[1]
    assert len(argv_log) == 2


def test_legacy_asr_embed_retry_rejects_changed_source_and_revoked_registration(asr_setup):
    app, _source, jobs, argv_log, overview, _original = asr_setup
    overview.update(
        files_done=4, files_pending=0, files_failed=0,
        completed_refs=[f'tg:-1009000:{message_id}' for message_id in range(1, 5)],
        embedding_segments_total=4, embedding_segments_done=0,
        embedding_segments_pending=4,
    )
    legacy = app.handle('client', 'embed-asr', SOURCE)
    old_fingerprint = _asr_embed_fingerprint(app, managed=False, legacy=True)
    with app.db:
        app.db.execute(
            'UPDATE requests SET fingerprint=? WHERE id=?',
            (old_fingerprint, legacy['request_id']),
        )
    jobs[legacy['job_id']].update(
        state='failed', error={'category': 'rate_limited'},
        last_provider_error={'http_code': 429, 'category': 'rate_limited'},
    )
    app.handle('client', 'job-status', legacy['request_id'])
    app.sources[SOURCE]['hashes']['messages.jsonl'] = 'b' * 64

    with pytest.raises(broker.Refused, match='SOURCE_REVISION_CHANGED'):
        app.handle('client', 'retry', legacy['request_id'])
    assert len(argv_log) == 1

    # Managed requests are checked against both the current grant and source
    # registration each time retry is attempted.
    _register_managed_telegram(app)
    managed = app.handle('client', 'embed-asr', SOURCE, 'sample-project')
    jobs[managed['job_id']].update(
        state='failed', error={'category': 'rate_limited'},
        last_provider_error={'http_code': 429, 'category': 'rate_limited'},
    )
    app.handle('client', 'job-status', managed['request_id'])
    app.authorized_projects.remove('sample-project')
    with pytest.raises(broker.Refused, match='PROJECT_NOT_ALLOWED'):
        app.handle('client', 'retry', managed['request_id'])
    assert len(argv_log) == 2
    app.authorized_projects.add('sample-project')
    with app.db:
        app.db.execute(
            'DELETE FROM managed_sources WHERE owner=? AND source=? AND project=?',
            ('client', SOURCE, 'sample-project'),
        )
    with pytest.raises(broker.Refused, match='SOURCE_NOT_REGISTERED'):
        app.handle('client', 'retry', managed['request_id'])
    assert len(argv_log) == 2


def test_legacy_asr_embed_retry_fails_closed_if_historical_model_is_not_current(
    asr_setup, monkeypatch,
):
    app, _source, jobs, argv_log, overview, _original = asr_setup
    overview.update(
        files_done=4, files_pending=0, files_failed=0,
        completed_refs=[f'tg:-1009000:{message_id}' for message_id in range(1, 5)],
        embedding_segments_total=4, embedding_segments_done=0,
        embedding_segments_pending=4,
    )
    old = app.handle('client', 'embed-asr', SOURCE)
    with app.db:
        app.db.execute(
            'UPDATE requests SET fingerprint=? WHERE id=?',
            (_asr_embed_fingerprint(app, managed=False, legacy=True), old['request_id']),
        )
    jobs[old['job_id']].update(
        state='failed', error={'category': 'rate_limited'},
        last_provider_error={'http_code': 429, 'category': 'rate_limited'},
    )
    app.handle('client', 'job-status', old['request_id'])
    monkeypatch.setattr(broker, 'MODEL_KEY', 'gemini-embedding-next:1536')

    with pytest.raises(broker.Refused, match='SOURCE_REVISION_CHANGED'):
        app.handle('client', 'retry', old['request_id'])
    assert len(argv_log) == 1


def _create_unbound_asr_embed_request(app, overview, *, managed):
    overview.update(
        files_done=4, files_pending=0, files_failed=0,
        completed_refs=[f'tg:-1009000:{message_id}' for message_id in range(1, 5)],
        embedding_segments_total=4, embedding_segments_done=0,
        embedding_segments_pending=4,
    )
    if managed:
        _register_managed_telegram(app)
    operation = 'managed_asr_embed' if managed else 'asr_embed'
    failed_calls = []

    def fail_submit(argv, *, idempotency_key):
        failed_calls.append((list(argv), idempotency_key))
        raise JobsError('simulated initial worker dispatch failure')

    app.submit = fail_submit
    with pytest.raises(JobsError, match='simulated initial worker dispatch failure'):
        if managed:
            app.handle('client', 'embed-asr', SOURCE, 'sample-project')
        else:
            app.handle('client', 'embed-asr', SOURCE)
    row = app.db.execute(
        'SELECT * FROM requests WHERE owner=? AND source=? AND operation=?',
        ('client', SOURCE, operation),
    ).fetchone()
    assert row is not None
    assert app.db.execute(
        'SELECT 1 FROM attempts WHERE request_id=? AND attempt=?',
        (row['id'], row['attempt']),
    ).fetchone() is None
    return row, failed_calls


@pytest.mark.parametrize(('managed', 'legacy'), [
    (False, False), (False, True), (True, False), (True, True),
])
def test_unbound_asr_embed_retry_validates_source_and_preserves_fingerprint_scope(
    asr_setup, managed, legacy,
):
    app, _source, jobs, argv_log, _overview, _original = asr_setup
    row, failed_calls = _create_unbound_asr_embed_request(
        app, _overview, managed=managed,
    )
    if legacy:
        legacy_fingerprint = _asr_embed_fingerprint(app, managed=managed, legacy=True)
        with app.db:
            app.db.execute(
                'UPDATE requests SET fingerprint=? WHERE id=?',
                (legacy_fingerprint, row['id']),
            )
            app.db.execute(
                'UPDATE asr_operation_slots SET fingerprint=? WHERE request_id=?',
                (legacy_fingerprint, row['id']),
            )

    original_argv = json.loads(row['argv'])
    retry_calls = []

    def accept_retry(argv, *, idempotency_key):
        retry_calls.append((list(argv), idempotency_key))
        job_id = str(uuid.uuid5(uuid.NAMESPACE_OID, idempotency_key))
        jobs.setdefault(job_id, {'state': 'queued', 'progress': {}})
        argv_log.append(list(argv))
        return {'job_id': job_id}

    app.submit = accept_retry
    retried = app.handle('client', 'retry', row['id'])

    assert retried['request_id'] == row['id']
    assert retried['attempt'] == row['attempt']
    assert len(retry_calls) == 1
    assert failed_calls[0][0] == original_argv
    assert retry_calls[0][0] == original_argv
    assert retry_calls[0][1] == failed_calls[0][1]
    assert app.db.execute(
        'SELECT count(*) FROM attempts WHERE request_id=?', (row['id'],),
    ).fetchone()[0] == 1
    assert app.db.execute(
        'SELECT request_id FROM asr_operation_slots WHERE project=? AND source=?',
        ('sample-project', SOURCE),
    ).fetchone()['request_id'] == row['id']
    repeated = app.handle('client', 'retry', row['id'])
    assert repeated['job_id'] == retried['job_id']
    assert repeated['attempt'] == retried['attempt']
    assert len(retry_calls) == 1


@pytest.mark.parametrize(('managed', 'change', 'legacy'), [
    (False, 'source', False), (True, 'source', False),
    (False, 'source', True), (True, 'source', True),
    (False, 'model', False), (True, 'model', False),
    (False, 'model', True), (True, 'model', True),
])
def test_unbound_asr_embed_retry_rejects_changed_source_or_model(
    asr_setup, monkeypatch, managed, change, legacy,
):
    app, _source, _jobs, argv_log, _overview, _original = asr_setup
    row, _failed_calls = _create_unbound_asr_embed_request(
        app, _overview, managed=managed,
    )
    if legacy:
        legacy_fingerprint = _asr_embed_fingerprint(app, managed=managed, legacy=True)
        with app.db:
            app.db.execute(
                'UPDATE requests SET fingerprint=? WHERE id=?',
                (legacy_fingerprint, row['id']),
            )
            app.db.execute(
                'UPDATE asr_operation_slots SET fingerprint=? WHERE request_id=?',
                (legacy_fingerprint, row['id']),
            )
    if change == 'source':
        if managed:
            with app.db:
                app.db.execute(
                    'UPDATE managed_sources SET metadata=? WHERE owner=? AND source=? AND project=?',
                    (json.dumps({'hashes': {'messages.jsonl': 'b' * 64,
                                            'services.jsonl': 'c' * 64,
                                            'manifest.json': 'd' * 64}}),
                     'client', SOURCE, 'sample-project'),
                )
        else:
            app.sources[SOURCE]['hashes']['messages.jsonl'] = 'b' * 64
    else:
        monkeypatch.setattr(broker, 'MODEL_KEY', 'gemini-embedding-next:1536')

    retry_calls = []

    def record_retry(argv, *, idempotency_key):
        retry_calls.append((list(argv), idempotency_key))
        return {'job_id': str(uuid.uuid5(uuid.NAMESPACE_OID, idempotency_key))}

    app.submit = record_retry
    with pytest.raises(broker.Refused, match='SOURCE_REVISION_CHANGED'):
        app.handle('client', 'retry', row['id'])
    assert retry_calls == []
    assert argv_log == []
    assert app.db.execute(
        'SELECT 1 FROM attempts WHERE request_id=?', (row['id'],),
    ).fetchone() is None


@pytest.mark.parametrize(('revocation', 'expected_error'), [
    ('project', 'PROJECT_NOT_ALLOWED'),
    ('source', 'SOURCE_NOT_REGISTERED'),
])
def test_unbound_managed_asr_embed_retry_rechecks_revoked_access(
    asr_setup, revocation, expected_error,
):
    app, _source, _jobs, argv_log, _overview, _original = asr_setup
    row, _failed_calls = _create_unbound_asr_embed_request(
        app, _overview, managed=True,
    )
    if revocation == 'project':
        app.authorized_projects.remove('sample-project')
    else:
        with app.db:
            app.db.execute(
                'DELETE FROM managed_sources WHERE owner=? AND source=? AND project=?',
                ('client', SOURCE, 'sample-project'),
            )

    retry_calls = []

    def record_retry(argv, *, idempotency_key):
        retry_calls.append((list(argv), idempotency_key))
        return {'job_id': str(uuid.uuid5(uuid.NAMESPACE_OID, idempotency_key))}

    app.submit = record_retry
    with pytest.raises(broker.Refused, match=expected_error):
        app.handle('client', 'retry', row['id'])
    assert retry_calls == []
    assert argv_log == []
    assert app.db.execute(
        'SELECT 1 FROM attempts WHERE request_id=?', (row['id'],),
    ).fetchone() is None


def test_embed_asr_repeat_returns_active_job_and_rechecks_registration(asr_setup):
    app, _source, _jobs, argv_log, overview, _original = asr_setup
    _register_managed_telegram(app)
    with app.db:
        app.db.execute(
            'INSERT INTO managed_sources(owner,source,project,provider,metadata,added) '
            'VALUES(?,?,?,?,?,?)',
            ('second-owner', SOURCE, 'sample-project', 'telegram',
             json.dumps({'hashes': app.sources[SOURCE]['hashes']}),
             '2026-01-01T00:00:00+00:00'),
        )
    overview.update(
        files_done=4, files_pending=0, files_failed=0,
        completed_refs=[f'tg:-1009000:{message_id}' for message_id in range(1, 5)],
        embedding_segments_total=4, embedding_segments_done=0,
        embedding_segments_pending=4,
    )
    first = app.handle('client', 'embed-asr', SOURCE, 'sample-project')
    again = app.handle('client', 'embed-asr', SOURCE, 'sample-project')
    assert again['request_id'] == first['request_id']
    assert again['job_id'] == first['job_id']
    assert len(argv_log) == 1
    with pytest.raises(broker.Refused, match='ASR_ACTIVE'):
        app.handle('second-owner', 'embed-asr', SOURCE, 'sample-project')
    with app.db:
        app.db.execute(
            'DELETE FROM managed_sources WHERE owner=? AND source=? AND project=?',
            ('client', SOURCE, 'sample-project'),
        )
    with pytest.raises(broker.Refused, match='SOURCE_NOT_REGISTERED'):
        app.handle('client', 'embed-asr', SOURCE, 'sample-project')
    assert len(argv_log) == 1


def test_legacy_embed_asr_repeat_returns_active_job(asr_setup):
    app, _source, _jobs, argv_log, overview, _original = asr_setup
    overview.update(
        files_done=4, files_pending=0, files_failed=0,
        completed_refs=[f'tg:-1009000:{message_id}' for message_id in range(1, 5)],
        embedding_segments_total=4, embedding_segments_done=0,
        embedding_segments_pending=4,
    )
    first = app.handle('client', 'embed-asr', SOURCE)
    again = app.handle('client', 'embed-asr', SOURCE)
    assert again['request_id'] == first['request_id']
    assert again['job_id'] == first['job_id']
    assert len(argv_log) == 1


def test_unbound_asr_cancel_confirms_tombstone_before_releasing_slot_and_restarts(asr_setup):
    app, _source, _jobs, argv_log, _overview, _original = asr_setup
    submit_calls = []
    original_submit = app.submit

    def fail_once(argv, *, idempotency_key):
        submit_calls.append(idempotency_key)
        if len(submit_calls) == 1:
            raise JobsError('simulated submission outage')
        return original_submit(argv, idempotency_key=idempotency_key)

    app.submit = fail_once
    with pytest.raises(JobsError, match='simulated submission outage'):
        app.handle('client', 'asr', SOURCE)
    old = app.db.execute(
        "SELECT * FROM requests WHERE source=? AND operation='asr_pilot'", (SOURCE,),
    ).fetchone()
    assert old is not None
    assert app.db.execute(
        'SELECT count(*) FROM asr_operation_slots WHERE request_id=?', (old['id'],),
    ).fetchone()[0] == 1

    original_worker = app.worker_api
    cancel_calls = []

    def worker_api(action, **kwargs):
        if action == 'cancel-idempotency':
            cancel_calls.append(kwargs['idempotency_key'])
            return {'found': False, 'job_id': None, 'state': 'cancelled',
                    'cancel_requested': False}
        return original_worker(action, **kwargs)

    app.worker_api = worker_api
    result = app.handle('client', 'cancel', old['id'])
    assert result == {
        'request_id': old['id'], 'job_id': None,
        'status': 'cancelled', 'cancel_requested': False,
    }
    assert app.db.execute(
        'SELECT count(*) FROM asr_operation_slots WHERE request_id=?', (old['id'],),
    ).fetchone()[0] == 0

    restarted = broker.Broker(
        app.root, app.sources, worker_api=worker_api, submit=app.submit,
        authorized_projects={'sample-project'},
    )
    try:
        assert restarted.handle('client', 'cancel', old['id']) == result
        with pytest.raises(broker.Refused, match='REQUEST_CANCELLED'):
            restarted.dispatch(restarted.row('client', old['id']))
        resumed = restarted.handle('client', 'asr', SOURCE)
    finally:
        restarted.db.close()

    assert resumed['request_id'] != old['id']
    assert resumed['job_id']
    assert len(cancel_calls) == 1
    assert len(submit_calls) == 2
    assert len(argv_log) == 1


def test_unbound_asr_cancel_keeps_slot_when_tombstone_result_is_uncertain(asr_setup):
    app, _source, _jobs, _argv_log, _overview, _original = asr_setup
    app.submit = lambda *_args, **_kwargs: (_ for _ in ()).throw(JobsError('submit failed'))
    with pytest.raises(JobsError, match='submit failed'):
        app.handle('client', 'asr', SOURCE)
    row = app.db.execute(
        "SELECT * FROM requests WHERE source=? AND operation='asr_pilot'", (SOURCE,),
    ).fetchone()
    original_worker = app.worker_api

    def unavailable(action, **kwargs):
        if action == 'cancel-idempotency':
            raise JobsError('worker unavailable')
        return original_worker(action, **kwargs)

    app.worker_api = unavailable
    with pytest.raises(broker.Refused, match='CANCEL_UNCONFIRMED'):
        app.handle('client', 'cancel', row['id'])
    assert app.row('client', row['id'])['state'] == 'cancel_pending'
    assert app.db.execute(
        'SELECT count(*) FROM asr_operation_slots WHERE request_id=?', (row['id'],),
    ).fetchone()[0] == 1
    with pytest.raises(broker.Refused, match='CANCEL_PENDING'):
        app.handle('client', 'asr', SOURCE)


def test_unbound_cancel_pending_blocks_dispatch_while_worker_confirmation_waits(asr_setup):
    app, _source, _jobs, _argv_log, _overview, _original = asr_setup
    submit_calls = []

    def fail_submit(argv, *, idempotency_key):
        submit_calls.append(idempotency_key)
        raise JobsError('simulated submission outage')

    app.submit = fail_submit
    with pytest.raises(JobsError, match='simulated submission outage'):
        app.handle('client', 'asr', SOURCE)
    row = app.db.execute(
        "SELECT * FROM requests WHERE source=? AND operation='asr_pilot'", (SOURCE,),
    ).fetchone()
    entered = threading.Event()
    release = threading.Event()
    original_worker = app.worker_api

    def delayed_tombstone(action, **kwargs):
        if action == 'cancel-idempotency':
            entered.set()
            assert release.wait(10)
            return {'found': False, 'job_id': None, 'state': 'cancelled',
                    'cancel_requested': False}
        return original_worker(action, **kwargs)

    app.worker_api = delayed_tombstone

    def cancel_from_separate_broker():
        canceler = broker.Broker(
            app.root, app.sources, worker_api=delayed_tombstone, submit=app.submit,
            authorized_projects={'sample-project'},
        )
        try:
            return canceler.handle('client', 'cancel', row['id'])
        finally:
            canceler.db.close()

    with ThreadPoolExecutor(max_workers=1) as pool:
        cancel = pool.submit(cancel_from_separate_broker)
        if not entered.wait(5):
            cancel.result(timeout=1)
            pytest.fail('cancel did not reach tombstone RPC')
        with pytest.raises(broker.Refused, match='CANCEL_PENDING'):
            app.handle('client', 'asr', SOURCE)
        assert len(submit_calls) == 1
        assert app.db.execute(
            'SELECT count(*) FROM asr_operation_slots WHERE request_id=?', (row['id'],),
        ).fetchone()[0] == 1
        release.set()
        assert cancel.result(timeout=10)['status'] == 'cancelled'


def test_unbound_found_job_cancel_reply_is_attempt_guarded(asr_setup):
    app, _source, _jobs, _argv_log, _overview, _original = asr_setup
    app.submit = lambda *_args, **_kwargs: (_ for _ in ()).throw(JobsError('submit failed'))
    with pytest.raises(JobsError, match='submit failed'):
        app.handle('client', 'asr', SOURCE)
    row = app.db.execute(
        "SELECT * FROM requests WHERE source=? AND operation='asr_pilot'", (SOURCE,),
    ).fetchone()

    def worker_api(action, **kwargs):
        if action == 'cancel-idempotency':
            # Inject the interleaving a delayed RPC must not overwrite: a newer
            # attempt and its slot now own this request identity.
            app.db.execute('BEGIN IMMEDIATE')
            try:
                app.db.execute(
                    "UPDATE requests SET attempt=2,state='submitting' WHERE id=?",
                    (row['id'],),
                )
                app.db.execute(
                    'INSERT INTO attempts(request_id,attempt,job_id,bound) VALUES(?,?,?,?)',
                    (row['id'], 2, 'new-attempt-job', '2026-11-28T00:00:00+00:00'),
                )
                app.db.commit()
            except BaseException:
                app.db.rollback()
                raise
            return {'found': True, 'job_id': str(uuid.uuid4()), 'state': 'cancelled',
                    'cancel_requested': False}
        raise AssertionError(action)

    app.worker_api = worker_api
    with pytest.raises(broker.Refused, match='CANCEL_UNCONFIRMED'):
        app.handle('client', 'cancel', row['id'])
    current = app.row('client', row['id'])
    assert current['attempt'] == 2
    assert current['state'] == 'submitting'
    assert app.db.execute(
        'SELECT request_id FROM asr_operation_slots WHERE project=? AND source=?',
        ('sample-project', SOURCE),
    ).fetchone()['request_id'] == row['id']


def test_bound_cancel_worker_error_keeps_asr_reservation(asr_setup):
    app, _source, _jobs, _argv_log, _overview, _original = asr_setup
    first = app.handle('client', 'asr', SOURCE)
    original_worker = app.worker_api

    def unavailable(action, **kwargs):
        if action == 'cancel':
            raise JobsError('worker unavailable')
        return original_worker(action, **kwargs)

    app.worker_api = unavailable
    with pytest.raises(broker.Refused, match='CANCEL_UNCONFIRMED'):
        app.handle('client', 'cancel', first['request_id'])
    assert app.db.execute(
        'SELECT count(*) FROM asr_operation_slots WHERE project=? AND source=?',
        ('sample-project', SOURCE),
    ).fetchone()[0] == 1


def test_asr_retry_uses_enabled_static_source_when_managed_candidate_is_normalized(asr_setup):
    app, _source, jobs, argv_log, _overview, _original = asr_setup
    app.authorized_projects.add('sample-project')
    static_entry = app.sources[SOURCE]
    with app.db:
        app.db.execute(
            'INSERT INTO managed_sources(owner,source,project,provider,metadata,added) '
            'VALUES(?,?,?,?,?,?)',
            ('client', SOURCE, 'sample-project', 'telegram',
             json.dumps({'hashes': static_entry['hashes']}), '2026-01-01T00:00:00+00:00'),
        )
    candidates = app._retry_source_candidates('client', SOURCE, 'sample-project')
    assert candidates[0][0].get('asr_enabled') is None
    assert any(candidate[0].get('asr_enabled') is True for candidate in candidates)
    first = app.handle('client', 'asr', SOURCE)
    original_argv = list(argv_log[-1])
    jobs[first['job_id']].update(
        state='failed', error={'category': 'rate_limited'},
        last_provider_error={'http_code': 429, 'category': 'rate_limited'},
    )

    retried = app.handle('client', 'retry', first['request_id'])

    assert retried['request_id'] == first['request_id']
    assert retried['attempt'] == 2
    assert retried['job_id'] != first['job_id']
    assert len(argv_log) == 2
    assert argv_log[0] == original_argv == argv_log[1]


def test_asr_retry_still_requires_current_static_asr_enablement(asr_setup):
    app, _source, jobs, argv_log, _overview, _original = asr_setup
    app.authorized_projects.add('sample-project')
    static_entry = app.sources[SOURCE]
    with app.db:
        app.db.execute(
            'INSERT INTO managed_sources(owner,source,project,provider,metadata,added) '
            'VALUES(?,?,?,?,?,?)',
            ('client', SOURCE, 'sample-project', 'telegram',
             json.dumps({'hashes': static_entry['hashes']}), '2026-01-01T00:00:00+00:00'),
        )
    first = app.handle('client', 'asr', SOURCE)
    jobs[first['job_id']].update(
        state='failed', error={'category': 'rate_limited'},
        last_provider_error={'http_code': 429, 'category': 'rate_limited'},
    )
    app.sources[SOURCE].pop('asr_enabled')

    with pytest.raises(broker.Refused, match='ASR_NOT_ENABLED'):
        app.handle('client', 'retry', first['request_id'])

    assert len(argv_log) == 1


def test_embed_asr_requires_asr_completion_and_uses_asr_only_job(asr_setup):
    app, _source, jobs, argv_log, overview, _original = asr_setup
    with pytest.raises(broker.Refused, match='ASR_INCOMPLETE'):
        app.handle('client', 'embed-asr', SOURCE)
    overview.update(files_done=1, files_pending=0, completed_refs=['tg:-1009000:1'])
    result = app.handle('client', 'embed-asr', SOURCE)
    assert argv_log[-1] == [
        'asr', 'embed', '--all-runs', '--project', 'sample-project',
        '--source-id', SOURCE,
    ]
    assert jobs[result['job_id']]['state'] == 'queued'
    assert result['request_id']


@pytest.mark.parametrize(("files_pending", "files_failed"), [(2, 0), (1, 1)])
def test_embed_asr_accepts_ready_transcripts_while_other_files_are_unfinished(
    asr_setup, files_pending, files_failed,
):
    app, _source, jobs, argv_log, overview, _original = asr_setup
    overview.update(
        files_done=1, files_pending=files_pending, files_failed=files_failed,
        embedding_segments_total=117, embedding_segments_done=0,
        embedding_segments_pending=117,
    )

    first = app.handle('client', 'embed-asr', SOURCE)

    assert first['request_id'] and first['job_id']
    assert argv_log[-1] == [
        'asr', 'embed', '--all-runs', '--project', 'sample-project',
        '--source-id', SOURCE,
    ]
    assert app.handle('client', 'embed-asr', SOURCE) == first
    assert len(argv_log) == 1

    jobs[first['job_id']].update(state='done', result={'status': 'done'})
    overview['embedding_segments_pending'] = 0
    # An identical replay still resolves to its original job even though the
    # other ASR files are pending or failed.
    assert app.handle('client', 'embed-asr', SOURCE) == first
    assert len(argv_log) == 1


def test_asr_and_embed_asr_fail_closed_until_operator_enables_source(asr_setup):
    app, _source, _jobs, argv_log, _overview, _original = asr_setup
    app.sources[SOURCE].pop('asr_enabled')
    with pytest.raises(broker.Refused, match='ASR_NOT_ENABLED'):
        app.handle('client', 'asr', SOURCE)
    with pytest.raises(broker.Refused, match='ASR_NOT_ENABLED'):
        app.handle('client', 'embed-asr', SOURCE)
    assert argv_log == []


def test_asr_workspace_skips_missing_oversize_and_provider_limit_without_mutating_source(
    asr_setup, monkeypatch,
):
    app, source_dir, _jobs, _argv, _overview, _original = asr_setup
    records = [json.loads(line) for line in (source_dir / 'messages.jsonl').read_text().splitlines()]
    sizes = {5: broker.ASR_MAX_MEDIA_BYTES + 1, 6: broker.ASR_MAX_FILE_BYTES + 1}
    for message_id, size in sizes.items():
        extension = 'ogg'
        directory = source_dir / 'media' / str(message_id)
        directory.mkdir(mode=0o700)
        path = directory / f'audio.{extension}'
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            os.ftruncate(fd, size)
        finally:
            os.close(fd)
        with path.open('rb') as media_stream:
            media_sha256 = hashlib.file_digest(media_stream, 'sha256').hexdigest()
        records.append({
            'message_id': message_id, 'topic_id': 1,
            'date': '2020-01-02T12:00:00+03:00', 'text': '',
            'sender_name': 'Example Author', 'chat_id': '-1009000',
            'media': {'type': 'voice_message', 'path': f'media/{message_id}/audio.ogg',
                      'size': size, 'max_file_bytes': 4_000_000_000,
                      'sha256': media_sha256},
        })
    records.append({
        'message_id': 7, 'topic_id': 1,
        'date': '2020-01-02T12:00:00+03:00', 'text': '',
        'sender_name': 'Example Author', 'chat_id': '-1009000',
        'media': {'type': 'audio_file', 'path': 'media/7/missing.ogg',
                  'size': 1234, 'max_file_bytes': 4_000_000_000,
                  'sha256': 'b' * 64},
    })
    messages = ''.join(json.dumps(item) + '\n' for item in records).encode()
    private_write(source_dir / 'messages.jsonl', messages)
    message_hash = hashlib.sha256(messages).hexdigest()
    manifest = json.loads((source_dir / 'manifest.json').read_text())
    manifest.update(message_count=len(records), messages_sha256=message_hash,
                    max_file_bytes=4_000_000_000, max_file_size_unit='bytes')
    manifest_data = json.dumps(manifest, sort_keys=True).encode()
    private_write(source_dir / 'manifest.json', manifest_data)
    app.sources[SOURCE]['hashes']['messages.jsonl'] = message_hash
    app.sources[SOURCE]['hashes']['manifest.json'] = hashlib.sha256(manifest_data).hexdigest()
    source_before = {
        name: (source_dir / name).read_bytes()
        for name in ('messages.jsonl', 'services.jsonl', 'manifest.json', 'services_manifest.json')
    }
    monkeypatch.setattr(
        broker.os, 'fstatvfs', lambda _fd: type('FS', (), {'f_bavail': 100_000_000_000, 'f_frsize': 1})(),
    )

    plan, workspace = app.asr_workspace(SOURCE, app.sources[SOURCE], source_dir, 'f' * 64, '')

    assert plan['files_total'] == len(records)
    assert plan['files_eligible'] == 4
    assert plan['skipped_by_reason'] == {
        'over_100_MiB': 1, 'provider_file_limit': 1, 'missing_media': 1,
    }
    assert not (workspace / 'unpacked/media/5/audio.ogg').exists()
    assert not (workspace / 'unpacked/media/6/audio.ogg').exists()
    assert not (workspace / 'unpacked/media/7/missing.ogg').exists()
    assert {
        name: (source_dir / name).read_bytes() for name in source_before
    } == source_before


def test_large_asr_workspace_is_streamed_and_reopens_with_the_same_limit(asr_setup):
    app, source_dir, _jobs, _argv, _overview, _original = asr_setup
    message_count = 4000
    payload = b"a"
    media_sha = hashlib.sha256(payload).hexdigest()
    messages_path = source_dir / "messages.jsonl"
    digest = hashlib.sha256()
    with messages_path.open("wb") as stream:
        for message_id in range(message_count, 0, -1):
            media_dir = source_dir / "media" / str(message_id)
            media_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
            media_dir.chmod(0o700)
            private_write(media_dir / "audio.ogg", payload)
            record = {
                "message_id": message_id,
                "topic_id": 1,
                "topic_id_status": "known",
                "date": "2020-01-02T12:00:00+03:00",
                "text": "x" * 10_000,
                "sender_name": "Example Author",
                "sender_id": 42,
                "chat_id": "-1009000",
                "media": {
                    "type": "voice_message", "path": f"media/{message_id}/audio.ogg",
                    "size": 1, "size_bytes": 1, "max_file_bytes": 4_000_000_000,
                    "sha256": media_sha, "export_status": "downloaded",
                },
            }
            encoded = (json.dumps(record, separators=(",", ":")) + "\n").encode()
            stream.write(encoded)
            digest.update(encoded)
    messages_path.chmod(0o600)
    message_hash = digest.hexdigest()
    manifest_path = source_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest.update(message_count=message_count, messages_sha256=message_hash,
                    max_file_bytes=4_000_000_000)
    manifest_bytes = (json.dumps(manifest, sort_keys=True) + "\n").encode()
    private_write(manifest_path, manifest_bytes)
    app.sources[SOURCE]["hashes"]["messages.jsonl"] = message_hash
    app.sources[SOURCE]["hashes"]["manifest.json"] = hashlib.sha256(manifest_bytes).hexdigest()

    tracemalloc.start()
    try:
        plan, workspace = app.asr_workspace(
            SOURCE, app.sources[SOURCE], source_dir, "f" * 64, "",
        )
        normalized = workspace / "normalized" / "messages.jsonl"
        assert normalized.stat().st_size > 38 * 1024**2
        again, reused = app.asr_workspace(
            SOURCE, app.sources[SOURCE], source_dir, "f" * 64, "",
        )
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert reused == workspace
    assert again == plan
    assert plan["files_eligible"] == message_count
    assert plan["files_total"] == message_count
    assert peak < 64 * 1024**2


def test_asr_workspace_writer_and_reader_share_the_same_plan_limit(asr_setup, monkeypatch):
    app, source_dir, _jobs, _argv, _overview, _original = asr_setup
    monkeypatch.setattr(broker, "ASR_PLAN_MAX_BYTES", 64)

    with pytest.raises(broker.Refused, match="ASR_PLAN_TOO_LARGE"):
        app.asr_workspace(SOURCE, app.sources[SOURCE], source_dir, "e" * 64, "")

    assert not list(source_dir.glob("asr-input-*"))
    assert not list(source_dir.glob(".asr-*"))
