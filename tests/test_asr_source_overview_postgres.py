from __future__ import annotations

import json
import os
import uuid
from pathlib import Path

import pytest

psycopg = pytest.importorskip('psycopg')
TEST_ENV = os.environ.get('KIBER_ANALYST_INGEST_TEST_ENV')
pytestmark = [
    pytest.mark.skipif(
        not TEST_ENV or not Path(TEST_ENV).is_file(),
        reason='set KIBER_ANALYST_INGEST_TEST_ENV to an isolated disposable test database env file',
    ),
    pytest.mark.usefixtures('disposable_postgres_credentials'),
]


def _connect(credentials: dict[str, str]):
    from conftest import connect_validated_postgres

    return connect_validated_postgres(credentials, psycopg.connect)


def _use_disposable_asr_database(monkeypatch: pytest.MonkeyPatch, credentials: dict[str, str]) -> None:
    from kiber_analyst import asr_embed

    monkeypatch.setattr(asr_embed, '_required_env', lambda _path: credentials)
    monkeypatch.setattr(asr_embed, '_connect', lambda _config: _connect(credentials))


def test_asr_overview_counts_current_model_vectors_read_only(
    disposable_postgres_credentials: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
):
    from kiber_analyst import load
    from kiber_analyst.asr_source_overview import asr_source_overview
    from kiber_analyst.embedding_contract import MODEL_KEY

    assert TEST_ENV is not None
    monkeypatch.setattr(load, 'ENV_PATH', Path(TEST_ENV))

    project = f'asr-overview-{uuid.uuid4().hex[:12]}'
    chat_id = f'-100{uuid.uuid4().int % 10**12 + 1}'
    source_id = f'telegram:{chat_id}:topic:17'
    external_ref = f'tg:{chat_id}:501'
    with _connect(disposable_postgres_credentials) as conn, conn.transaction():
        project_id = conn.execute(
            'INSERT INTO projects(slug,title) VALUES(%s,%s) RETURNING id',
            (project, 'Synthetic ASR overview'),
        ).fetchone()[0]
        source_db_id = conn.execute(
            "INSERT INTO sources(project_id,kind,external_id) VALUES(%s,'telegram',%s) RETURNING id",
            (project_id, chat_id),
        ).fetchone()[0]
        document_id = conn.execute(
            "INSERT INTO documents(source_id,doc_type,meta) VALUES(%s,'export',%s::jsonb) RETURNING id",
            (source_db_id, json.dumps({'export_scope': 'topic', 'topic_id': 17})),
        ).fetchone()[0]
        group_document_id = conn.execute(
            "INSERT INTO documents(source_id,doc_type,meta) VALUES(%s,'export',%s::jsonb) RETURNING id",
            (source_db_id, json.dumps({'export_scope': 'chat', 'topic_id': None})),
        ).fetchone()[0]
        conn.execute(
            'INSERT INTO segments(document_id,seq,text,external_ref,meta) '
            'VALUES(%s,1,%s,%s,%s::jsonb)',
            (document_id, 'synthetic audio message', external_ref,
             json.dumps({'topic_id': 17, 'media_type': 'voice_message',
                         'media_path': 'media/501/audio.ogg',
                         'media_export': {'size': 4096}})),
        )
        group_external_ref = f'tg:{chat_id}:502'
        conn.execute(
            'INSERT INTO segments(document_id,seq,text,external_ref,meta) '
            'VALUES(%s,1,%s,%s,%s::jsonb)',
            (group_document_id, 'synthetic group audio message', group_external_ref,
             json.dumps({'media_type': 'audio_file', 'media_path': 'media/502/audio.mp3',
                         'media_export': {'size': 4096}})),
        )
        run_id = conn.execute(
            "INSERT INTO asr_runs(project_id,run_key,provider,model,language,status,finished_at) "
            "VALUES(%s,%s,'groq','whisper-large-v3-turbo','ru','done',now()) RETURNING id",
            (project_id, f'run-{uuid.uuid4().hex}'),
        ).fetchone()[0]
        conn.execute(
            "INSERT INTO asr_results(run_id,external_ref,audio_sha256,status,text) "
            "VALUES(%s,%s,%s,'complete','synthetic transcript')",
            (run_id, external_ref, 'a' * 64),
        )
        asr_segment_ids = []
        for number, text in enumerate((
            'first nonempty', 'second nonempty', '   ', '\t \n\r', '\n', '\t',
            '\u00a0', '\u2003',
        )):
            asr_segment_ids.append(conn.execute(
                'INSERT INTO asr_segments(run_id,external_ref,segment_no,start_ms,end_ms,text) '
                'VALUES(%s,%s,%s,%s,%s,%s) RETURNING id',
                (run_id, external_ref, number, number * 100, number * 100 + 100, text),
            ).fetchone()[0])
        group_run_id = conn.execute(
            "INSERT INTO asr_runs(project_id,run_key,provider,model,language,status,finished_at) "
            "VALUES(%s,%s,'groq','whisper-large-v3-turbo','ru','done',now()) RETURNING id",
            (project_id, f'run-group-{uuid.uuid4().hex}'),
        ).fetchone()[0]
        conn.execute(
            "INSERT INTO asr_results(run_id,external_ref,audio_sha256,status,text) "
            "VALUES(%s,%s,%s,'complete','synthetic group transcript')",
            (group_run_id, group_external_ref, 'b' * 64),
        )
        group_asr_segment_ids = []
        for number, text in enumerate(('group transcript', '   ')):
            group_asr_segment_ids.append(conn.execute(
                'INSERT INTO asr_segments(run_id,external_ref,segment_no,start_ms,end_ms,text) '
                'VALUES(%s,%s,%s,%s,%s,%s) RETURNING id',
                (group_run_id, group_external_ref, number, number * 100,
                 number * 100 + 100, text),
            ).fetchone()[0])
        vector = '[' + ','.join(['0'] * 1536) + ']'
        conn.execute(
            'INSERT INTO embeddings(project_id,owner_table,owner_id,model,embedding) '
            'VALUES(%s,\'asr_segments\',%s,%s,%s::vector)',
            (project_id, str(asr_segment_ids[0]), MODEL_KEY, vector),
        )
        conn.execute(
            'INSERT INTO embeddings(project_id,owner_table,owner_id,model,embedding) '
            'VALUES(%s,\'asr_segments\',%s,%s,%s::vector)',
            (project_id, str(group_asr_segment_ids[0]), MODEL_KEY, vector),
        )

    result = asr_source_overview(source_id, project)

    assert result['files_total'] == 1
    assert result['files_done'] == 1
    assert result['files_pending'] == 0
    assert result['segments'] == 8
    assert result['empty'] == 6
    assert result['embedding_segments_total'] == 2
    assert result['embedding_segments_done'] == 1
    assert result['embedding_segments_pending'] == 1

    group_result = asr_source_overview(f'telegram:{chat_id}:group', project)

    assert group_result['documents'] == 1
    assert group_result['files_total'] == 1
    assert group_result['files_done'] == 1
    assert group_result['files_pending'] == 0
    assert group_result['segments'] == 2
    assert group_result['empty'] == 1
    assert group_result['embedding_segments_total'] == 1
    assert group_result['embedding_segments_done'] == 1
    assert group_result['embedding_segments_pending'] == 0

    with _connect(disposable_postgres_credentials) as conn:
        assert conn.execute(
            'SELECT count(*) FROM embeddings WHERE owner_table=%s AND owner_id=%s AND model=%s',
            ('asr_segments', str(asr_segment_ids[0]), MODEL_KEY),
        ).fetchone()[0] == 1


def test_asr_embed_retry_reuses_model_scoped_checkpoint_without_resending_vectors(
    disposable_postgres_credentials: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
):
    from kiber_analyst.asr_embed import _scope_key, embed_asr
    from kiber_analyst.embedding_contract import DIMENSIONS, MODEL_KEY

    assert TEST_ENV is not None
    _use_disposable_asr_database(monkeypatch, disposable_postgres_credentials)
    project = f'asr-embed-retry-{uuid.uuid4().hex[:12]}'
    chat_id = f'-100{uuid.uuid4().int % 10**12 + 1}'
    source_id = f'telegram:{chat_id}:topic:17'
    external_ref = f'tg:{chat_id}:901'
    run_key = f'asr-run-{uuid.uuid4().hex}'
    with _connect(disposable_postgres_credentials) as conn, conn.transaction():
        project_id = conn.execute(
            'INSERT INTO projects(slug,title) VALUES(%s,%s) RETURNING id',
            (project, 'Synthetic ASR embedding retry'),
        ).fetchone()[0]
        source_db_id = conn.execute(
            "INSERT INTO sources(project_id,kind,external_id) "
            "VALUES(%s,'telegram',%s) RETURNING id",
            (project_id, chat_id),
        ).fetchone()[0]
        document_id = conn.execute(
            "INSERT INTO documents(source_id,doc_type,meta) "
            "VALUES(%s,'export',%s::jsonb) RETURNING id",
            (source_db_id, json.dumps({'export_scope': 'topic', 'topic_id': 17})),
        ).fetchone()[0]
        conn.execute(
            'INSERT INTO segments(document_id,seq,text,external_ref,meta) '
            'VALUES(%s,1,%s,%s,%s::jsonb)',
            (document_id, 'synthetic source message', external_ref,
             json.dumps({'topic_id': 17})),
        )
        asr_run_id = conn.execute(
            "INSERT INTO asr_runs(project_id,run_key,provider,model,language,status,finished_at) "
            "VALUES(%s,%s,'groq','whisper-large-v3-turbo','ru','done',now()) RETURNING id",
            (project_id, run_key),
        ).fetchone()[0]
        conn.execute(
            "INSERT INTO asr_results(run_id,external_ref,audio_sha256,status,text) "
            "VALUES(%s,%s,%s,'complete','synthetic transcript')",
            (asr_run_id, external_ref, 'c' * 64),
        )
        segment_ids = [
            conn.execute(
                'INSERT INTO asr_segments(run_id,external_ref,segment_no,start_ms,end_ms,text) '
                'VALUES(%s,%s,%s,%s,%s,%s) RETURNING id',
                (asr_run_id, external_ref, number, number * 100, number * 100 + 100, text),
            ).fetchone()[0]
            for number, text in enumerate(('already embedded transcript', 'pending transcript'))
        ]
        vector = '[' + ','.join(['1'] + ['0'] * (DIMENSIONS - 1)) + ']'
        conn.execute(
            'INSERT INTO embeddings(project_id,owner_table,owner_id,model,embedding) '
            'VALUES(%s,\'asr_segments\',%s,%s,%s::vector)',
            (project_id, str(segment_ids[0]), MODEL_KEY, vector),
        )
        checkpoint = {
            'scope_key': _scope_key(project, None, source_id),
            'model': MODEL_KEY,
            'last_asr_segment_id': segment_ids[0],
            'inserted': 1,
            'skipped_existing': 0,
            'skipped_empty': 0,
        }
        embed_run_id = conn.execute(
            "INSERT INTO runs(project_id,kind,status,checkpoint,error) "
            "VALUES(%s,'asr_embed','failed',%s::jsonb,'synthetic retryable interruption') "
            'RETURNING id',
            (project_id, json.dumps(checkpoint)),
        ).fetchone()[0]

    provider_inputs: list[list[str]] = []

    def fake_embedding(texts: list[str]):
        provider_inputs.append(list(texts))
        return [[0.0] * DIMENSIONS for _ in texts], len(texts)

    result = embed_asr(
        project=project, all_runs=True, source_id=source_id,
        env_path=Path(TEST_ENV), embedding_call=fake_embedding,
    )

    assert result['runs_id'] == str(embed_run_id)
    assert result['selected'] == 1
    assert result['inserted'] == 2  # prior checkpoint count plus this retry
    assert result['skipped_existing'] == 1
    assert provider_inputs == [['pending transcript']]
    with _connect(disposable_postgres_credentials) as conn:
        assert conn.execute(
            "SELECT count(*) FROM runs WHERE project_id=%s AND kind='asr_embed'",
            (project_id,),
        ).fetchone()[0] == 1
        assert conn.execute(
            'SELECT count(*) FROM embeddings '
            "WHERE project_id=%s AND owner_table='asr_segments' AND model=%s",
            (project_id, MODEL_KEY),
        ).fetchone()[0] == 2
        assert conn.execute(
            'SELECT count(*) FROM embeddings WHERE owner_table=%s AND owner_id=%s AND model=%s',
            ('asr_segments', str(segment_ids[0]), MODEL_KEY),
        ).fetchone()[0] == 1
        assert conn.execute(
            'SELECT embedding::text FROM embeddings '
            'WHERE owner_table=%s AND owner_id=%s AND model=%s',
            ('asr_segments', str(segment_ids[0]), MODEL_KEY),
        ).fetchone()[0].startswith('[1,0')


def test_asr_overview_uses_one_repeatable_read_snapshot(
    disposable_postgres_credentials: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
):
    from kiber_analyst import load
    from kiber_analyst.asr_source_overview import asr_source_overview
    from kiber_analyst.embedding_contract import MODEL_KEY

    assert TEST_ENV is not None
    monkeypatch.setattr(load, 'ENV_PATH', Path(TEST_ENV))
    project = f'asr-overview-snapshot-{uuid.uuid4().hex[:12]}'
    chat_id = f'-100{uuid.uuid4().int % 10**12 + 1}'
    source_id = f'telegram:{chat_id}:topic:29'
    external_ref = f'tg:{chat_id}:702'

    with _connect(disposable_postgres_credentials) as conn, conn.transaction():
        project_id = conn.execute(
            'INSERT INTO projects(slug,title) VALUES(%s,%s) RETURNING id',
            (project, 'Synthetic repeatable read snapshot'),
        ).fetchone()[0]
        source_db_id = conn.execute(
            "INSERT INTO sources(project_id,kind,external_id) "
            "VALUES(%s,'telegram',%s) RETURNING id",
            (project_id, chat_id),
        ).fetchone()[0]
        document_id = conn.execute(
            "INSERT INTO documents(source_id,doc_type,meta) "
            "VALUES(%s,'export',%s::jsonb) RETURNING id",
            (source_db_id, json.dumps({'export_scope': 'topic', 'topic_id': 29})),
        ).fetchone()[0]
        conn.execute(
            'INSERT INTO segments(document_id,seq,text,external_ref,meta) '
            'VALUES(%s,1,%s,%s,%s::jsonb)',
            (document_id, 'synthetic pending voice message', external_ref,
             json.dumps({'topic_id': 29, 'media_type': 'voice_message',
                         'media_path': 'media/702/audio.ogg',
                         'media_export': {'size': 4096}})),
        )

    completion_written = False

    def write_completion_after_snapshot() -> None:
        nonlocal completion_written
        if completion_written:
            return
        completion_written = True
        with _connect(disposable_postgres_credentials) as conn, conn.transaction():
            run_id = conn.execute(
                "INSERT INTO asr_runs(project_id,run_key,provider,model,language,status,finished_at) "
                "VALUES(%s,%s,'groq','whisper-large-v3-turbo','ru','done',now()) RETURNING id",
                (project_id, f'snapshot-run-{uuid.uuid4().hex}'),
            ).fetchone()[0]
            segment_id = conn.execute(
                "INSERT INTO asr_segments(run_id,external_ref,segment_no,start_ms,end_ms,text) "
                'VALUES(%s,%s,0,0,100,%s) RETURNING id',
                (run_id, external_ref, 'transcribed after overview snapshot'),
            ).fetchone()[0]
            conn.execute(
                "INSERT INTO asr_results(run_id,external_ref,audio_sha256,status,text) "
                "VALUES(%s,%s,%s,'complete','transcribed after overview snapshot')",
                (run_id, external_ref, 'c' * 64),
            )
            vector = '[' + ','.join(['0'] * 1536) + ']'
            conn.execute(
                'INSERT INTO embeddings(project_id,owner_table,owner_id,model,embedding) '
                "VALUES(%s,'asr_segments',%s,%s,%s::vector)",
                (project_id, str(segment_id), MODEL_KEY, vector),
            )

    real_connect = load._connect

    class SnapshotRaceConnection:
        def __init__(self, connection):
            self.connection = connection

        def __enter__(self):
            self.connection.__enter__()
            return self

        def __exit__(self, exc_type, exc, traceback):
            return self.connection.__exit__(exc_type, exc, traceback)

        def transaction(self):
            return self.connection.transaction()

        def execute(self, query, params=None):
            cursor = self.connection.execute(query, params)
            if query.lstrip().startswith('SELECT count(*) FROM documents d'):
                write_completion_after_snapshot()
            return cursor

    monkeypatch.setattr(load, '_connect', lambda path: SnapshotRaceConnection(real_connect(path)))
    result = asr_source_overview(source_id, project)

    assert completion_written is True
    assert result['files_total'] == 1
    assert result['files_done'] == 0
    assert result['files_pending'] == 1
    assert result['segments'] == 0
    assert result['embedding_segments_total'] == 0
    with _connect(disposable_postgres_credentials) as conn:
        assert conn.execute(
            "SELECT count(*) FROM asr_results r JOIN asr_runs ar ON ar.id=r.run_id "
            "WHERE ar.project_id=%s AND r.external_ref=%s AND r.status='complete'",
            (project_id, external_ref),
        ).fetchone()[0] == 1
        assert conn.execute(
            "SELECT count(*) FROM embeddings WHERE project_id=%s "
            "AND owner_table='asr_segments' AND model=%s",
            (project_id, MODEL_KEY),
        ).fetchone()[0] == 1


def test_asr_embedding_scope_separates_chats_with_same_topic_id(
    disposable_postgres_credentials: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
):
    from kiber_analyst.asr_embed import embed_asr

    assert TEST_ENV is not None
    _use_disposable_asr_database(monkeypatch, disposable_postgres_credentials)
    project = f'asr-chat-scope-{uuid.uuid4().hex[:12]}'
    chats = ['-100' + str(uuid.uuid4().int % 10**12 + 1),
             '-200' + str(uuid.uuid4().int % 10**12 + 1)]
    sources: dict[tuple[str, str], str] = {}
    with _connect(disposable_postgres_credentials) as conn, conn.transaction():
        project_id = conn.execute(
            'INSERT INTO projects(slug,title) VALUES(%s,%s) RETURNING id',
            (project, 'Synthetic ASR chat isolation'),
        ).fetchone()[0]
        for chat_index, chat_id in enumerate(chats):
            source_db_id = conn.execute(
                "INSERT INTO sources(project_id,kind,external_id) "
                "VALUES(%s,'telegram',%s) RETURNING id",
                (project_id, chat_id),
            ).fetchone()[0]
            for scope_name, metadata in (
                ('topic', {'export_scope': 'topic', 'topic_id': 17}),
                ('group', {'export_scope': 'chat', 'topic_id': None}),
            ):
                source_id = (f'telegram:{chat_id}:topic:17' if scope_name == 'topic'
                             else f'telegram:{chat_id}:group')
                sources[(chat_id, scope_name)] = source_id
                document_id = conn.execute(
                    "INSERT INTO documents(source_id,doc_type,meta) "
                    "VALUES(%s,'export',%s::jsonb) RETURNING id",
                    (source_db_id, json.dumps(metadata)),
                ).fetchone()[0]
                external_ref = f'tg:{chat_id}:{100 + chat_index * 10 + int(scope_name == "group")}'
                conn.execute(
                    'INSERT INTO segments(document_id,seq,text,external_ref,meta) '
                    'VALUES(%s,1,%s,%s,%s::jsonb)',
                    (document_id, f'{scope_name} transcript from chat {chat_index}', external_ref,
                     json.dumps({'topic_id': 17 if scope_name == 'topic' else None,
                                 'media_type': 'voice_message', 'media_path': 'media/1/audio.ogg',
                                 'media_export': {'size': 4096}})),
                )
                run_id = conn.execute(
                    "INSERT INTO asr_runs(project_id,run_key,provider,model,language,status,finished_at) "
                    "VALUES(%s,%s,'groq','whisper-large-v3-turbo','ru','done',now()) RETURNING id",
                    (project_id, f'{scope_name}-{chat_index}-{uuid.uuid4().hex}'),
                ).fetchone()[0]
                conn.execute(
                    "INSERT INTO asr_results(run_id,external_ref,audio_sha256,status,text) "
                    "VALUES(%s,%s,%s,'complete','synthetic transcript')",
                    (run_id, external_ref, (hex(chat_index + 1)[-1] * 64)),
                )
                conn.execute(
                    'INSERT INTO asr_segments(run_id,external_ref,segment_no,start_ms,end_ms,text) '
                    'VALUES(%s,%s,0,0,100,%s)',
                    (run_id, external_ref, f'{scope_name} transcript from chat {chat_index}'),
                )

    calls: list[str] = []

    def fake_embedding(texts: list[str]):
        calls.extend(texts)
        return [[0.0] * 1536 for _ in texts], len(texts)

    for chat_index, chat_id in enumerate(chats):
        for scope_name in ('topic', 'group'):
            before = len(calls)
            result = embed_asr(
                project=project, all_runs=True,
                source_id=sources[(chat_id, scope_name)],
                env_path=Path(TEST_ENV), embedding_call=fake_embedding,
            )
            assert result['inserted'] == 1
            assert calls[before:] == [f'{scope_name} transcript from chat {chat_index}']


def test_partial_asr_embeddings_only_ready_segments_and_resume_idempotently(
    disposable_postgres_credentials: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
):
    from kiber_analyst import asr_embed, load
    from kiber_analyst.asr_embed import ASREmbedError, embed_asr
    from kiber_analyst.asr_source_overview import asr_source_overview
    from kiber_analyst.embedding_contract import DIMENSIONS, MODEL_KEY

    assert TEST_ENV is not None
    monkeypatch.setattr(load, 'ENV_PATH', Path(TEST_ENV))
    _use_disposable_asr_database(monkeypatch, disposable_postgres_credentials)
    project = f'asr-partial-embed-{uuid.uuid4().hex[:12]}'
    chat_id = f'-100{uuid.uuid4().int % 10**12 + 1}'
    source_id = f'telegram:{chat_id}:topic:17'
    external_refs = [f'tg:{chat_id}:{900 + index}' for index in range(3)]
    with _connect(disposable_postgres_credentials) as conn, conn.transaction():
        project_id = conn.execute(
            'INSERT INTO projects(slug,title) VALUES(%s,%s) RETURNING id',
            (project, 'Synthetic partial ASR embedding'),
        ).fetchone()[0]
        source_db_id = conn.execute(
            "INSERT INTO sources(project_id,kind,external_id) "
            "VALUES(%s,'telegram',%s) RETURNING id",
            (project_id, chat_id),
        ).fetchone()[0]
        document_id = conn.execute(
            "INSERT INTO documents(source_id,doc_type,meta) "
            "VALUES(%s,'export',%s::jsonb) RETURNING id",
            (source_db_id, json.dumps({'export_scope': 'topic', 'topic_id': 17})),
        ).fetchone()[0]
        for index, external_ref in enumerate(external_refs):
            conn.execute(
                'INSERT INTO segments(document_id,seq,text,external_ref,meta) '
                'VALUES(%s,%s,%s,%s,%s::jsonb)',
                (document_id, index + 1, f'audio message {index}', external_ref,
                 json.dumps({'topic_id': 17, 'media_type': 'voice_message',
                             'media_path': f'media/{900 + index}/voice.ogg',
                             'media_export': {'size': 4096}})),
            )
        pilot_run_id = conn.execute(
            "INSERT INTO asr_runs(project_id,run_key,provider,model,language,status,finished_at) "
            "VALUES(%s,%s,'groq','whisper-large-v3-turbo','ru','done',now()) RETURNING id",
            (project_id, f'pilot-{uuid.uuid4().hex}'),
        ).fetchone()[0]
        conn.execute(
            "INSERT INTO asr_results(run_id,external_ref,audio_sha256,status,text) "
            "VALUES(%s,%s,%s,'complete','pilot transcript')",
            (pilot_run_id, external_refs[0], 'a' * 64),
        )
        pilot_segment_ids = []
        pilot_texts = [f'pilot transcript segment {index}' for index in range(120)]
        pilot_texts[20] = '   '
        pilot_texts[55] = '\t\n'
        pilot_texts[91] = '\n'
        for index, text in enumerate(pilot_texts):
            pilot_segment_ids.append(conn.execute(
                'INSERT INTO asr_segments(run_id,external_ref,segment_no,start_ms,end_ms,text) '
                'VALUES(%s,%s,%s,%s,%s,%s) RETURNING id',
                (pilot_run_id, external_refs[0], index, index * 100, index * 100 + 100, text),
            ).fetchone()[0])

    overview = asr_source_overview(source_id, project)
    assert (overview['files_total'], overview['files_done'], overview['files_pending']) == (3, 1, 2)
    assert (overview['segments'], overview['empty']) == (120, 3)
    assert (overview['embedding_segments_total'], overview['embedding_segments_pending']) == (117, 117)

    # Keep the test isolated while making the embedding function use the same
    # guarded disposable connection path as the rest of this integration suite.
    provider_inputs: list[str] = []
    calls = 0

    def fail_after_one_batch(texts: list[str]):
        nonlocal calls
        calls += 1
        provider_inputs.extend(texts)
        if calls == 2:
            raise ASREmbedError('synthetic partial provider failure')
        return [[0.0] * DIMENSIONS for _ in texts], len(texts)

    with pytest.raises(ASREmbedError, match='synthetic partial provider failure'):
        embed_asr(
            project=project, all_runs=True, source_id=source_id,
            env_path=Path(TEST_ENV), embedding_call=fail_after_one_batch,
        )
    assert calls == 2
    assert len(provider_inputs) == 117
    assert set(provider_inputs) == {text for text in pilot_texts if text.strip()}

    with _connect(disposable_postgres_credentials) as conn:
        assert conn.execute(
            "SELECT count(*) FROM embeddings WHERE project_id=%s "
            "AND owner_table='asr_segments' AND model=%s",
            (project_id, MODEL_KEY),
        ).fetchone()[0] == asr_embed.BATCH_SIZE
        assert conn.execute(
            "SELECT count(*) FROM embeddings WHERE owner_table='asr_segments' "
            "AND owner_id = ANY(%s)",
            ([str(pilot_segment_ids[index]) for index, text in enumerate(pilot_texts)
              if not text.strip()],),
        ).fetchone()[0] == 0

    retry_inputs: list[str] = []

    def retry_embedding(texts: list[str]):
        retry_inputs.extend(texts)
        return [[0.0] * DIMENSIONS for _ in texts], len(texts)

    retried = embed_asr(
        project=project, all_runs=True, source_id=source_id,
        env_path=Path(TEST_ENV), embedding_call=retry_embedding,
    )
    assert retried['selected'] == 117 - asr_embed.BATCH_SIZE
    assert retried['inserted'] == 117
    assert retried['skipped_existing'] == asr_embed.BATCH_SIZE
    assert retried['skipped_empty'] == 3
    assert len(retry_inputs) == 117 - asr_embed.BATCH_SIZE
    with _connect(disposable_postgres_credentials) as conn:
        assert conn.execute(
            "SELECT count(*) FROM embeddings WHERE project_id=%s "
            "AND owner_table='asr_segments' AND model=%s",
            (project_id, MODEL_KEY),
        ).fetchone()[0] == 117

    # Completing ASR for the other two files creates a new embedding backlog;
    # the already-indexed pilot segments remain untouched and are not resent.
    with _connect(disposable_postgres_credentials) as conn, conn.transaction():
        for index, external_ref in enumerate(external_refs[1:], start=1):
            conn.execute(
                "INSERT INTO asr_results(run_id,external_ref,audio_sha256,status,text) "
                "VALUES(%s,%s,%s,'complete',%s)",
                (pilot_run_id, external_ref, f'{index + 1:x}' * 64, f'transcript {index}'),
            )
            for segment_no, text in enumerate((f'new file {index} transcript', '  ')):
                conn.execute(
                    'INSERT INTO asr_segments(run_id,external_ref,segment_no,start_ms,end_ms,text) '
                    'VALUES(%s,%s,%s,%s,%s,%s)',
                    (pilot_run_id, external_ref, segment_no, segment_no * 100,
                     segment_no * 100 + 100, text),
                )

    finished = asr_source_overview(source_id, project)
    assert (finished['files_done'], finished['files_pending']) == (3, 0)
    assert (finished['embedding_segments_done'], finished['embedding_segments_pending']) == (117, 2)
    later_inputs: list[str] = []
    later = embed_asr(
        project=project, all_runs=True, source_id=source_id, env_path=Path(TEST_ENV),
        embedding_call=lambda texts: (
            later_inputs.extend(texts) or [[0.0] * DIMENSIONS for _ in texts], len(texts),
        ),
    )
    assert later['selected'] == later['inserted'] == 2
    assert set(later_inputs) == {'new file 1 transcript', 'new file 2 transcript'}
    repeated = embed_asr(
        project=project, all_runs=True, source_id=source_id, env_path=Path(TEST_ENV),
        embedding_call=lambda texts: pytest.fail(f'unexpected provider call for {len(texts)} items'),
    )
    assert repeated['selected'] == 0
    with _connect(disposable_postgres_credentials) as conn:
        assert conn.execute(
            "SELECT count(*) FROM embeddings WHERE project_id=%s "
            "AND owner_table='asr_segments' AND model=%s",
            (project_id, MODEL_KEY),
        ).fetchone()[0] == 119
