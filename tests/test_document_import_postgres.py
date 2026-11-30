from __future__ import annotations

import hashlib
import io
import os
import stat
import threading
from pathlib import Path

import pytest

from kiber_analyst import document_control, document_import, document_transfer
from kiber_analyst.document_import import DocumentImportError
from kiber_analyst.migrate import run_migrations
from kiber_analyst.search_core import execute_search

ROOT = Path(__file__).parents[1]
BASELINE_SQL = ROOT / "tests/fixtures/migration_runner_baseline.sql"
ADMIN_DSN = os.environ.get("KIBER_ANALYST_MIGRATION_TEST_ADMIN_DSN")
pytestmark = [
    pytest.mark.skipif(
        not ADMIN_DSN,
        reason="set KIBER_ANALYST_MIGRATION_TEST_ADMIN_DSN for disposable PostgreSQL",
    ),
    pytest.mark.usefixtures("loopback_postgres_driver"),
]


def test_document_import_versions_idempotency_dry_run_and_project_isolation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    psycopg = pytest.importorskip("psycopg")
    from psycopg.conninfo import conninfo_to_dict, make_conninfo

    assert ADMIN_DSN is not None
    info = conninfo_to_dict(ADMIN_DSN)
    assert info.get("host") in {"127.0.0.1", "localhost", "::1"}
    assert info.get("dbname", "postgres") == "postgres"
    admin = psycopg.connect(ADMIN_DSN, autocommit=True)
    database_created = False
    transfer_server = None
    transfer_thread = None
    try:
        if admin.execute("SELECT 1 FROM pg_database WHERE datname='knowledge'").fetchone():
            pytest.fail("refusing to use an existing database named knowledge")
        if admin.execute(
            "SELECT 1 FROM pg_roles WHERE rolname IN "
            "('knowledge_owner','knowledge_app','knowledge_reader') LIMIT 1"
        ).fetchone():
            pytest.fail("refusing to use pre-existing knowledge roles")
        admin.execute("CREATE DATABASE knowledge")
        database_created = True
        dsn = make_conninfo(ADMIN_DSN, dbname="knowledge")
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(BASELINE_SQL.read_text(encoding="utf-8"))
        migrated = run_migrations(dsn)
        assert migrated["pending"] == []
        assert migrated["applied"][-1] == "0010_document_revisions"

        with psycopg.connect(dsn) as conn:
            conn.execute(
                "INSERT INTO projects(id,slug,title) VALUES "
                "('00000000-0000-0000-0000-000000000101','project-a','Project A'),"
                "('00000000-0000-0000-0000-000000000102','project-b','Project B'),"
                "('00000000-0000-0000-0000-000000000103','project-foreign','Foreign')"
            )
            conn.execute(
                "INSERT INTO project_access(project_id,principal,role,grant_source) VALUES "
                "('00000000-0000-0000-0000-000000000101','owner-a','owner','delegation'),"
                "('00000000-0000-0000-0000-000000000102','owner-a','manager','delegation'),"
                "('00000000-0000-0000-0000-000000000103','owner-b','owner','delegation')"
            )

        def app_connection(_config):
            conn = psycopg.connect(dsn)
            conn.execute("SET ROLE knowledge_app")
            conn.commit()
            return conn

        monkeypatch.setattr(document_import, "_connect", app_connection)
        monkeypatch.setattr(document_import, "_required_env", lambda _path: {})
        monkeypatch.setattr(document_import, "read_project_access_policy", lambda _path: None)

        data_root = tmp_path / "private-data"
        data_root.mkdir(mode=0o700)
        transfer_socket = tmp_path / "document-transfer.sock"
        transfer_server = document_transfer._Server(
            str(transfer_socket),
            {
                "version": 1, "socket_path": str(transfer_socket),
                "data_root": str(data_root), "broker_socket": str(tmp_path / "broker.sock"),
                "allowed_uids": [os.getuid()], "socket_gid": os.getgid(),
                "storage_limit_bytes": 16 * 1024 * 1024, "min_free_bytes": 0,
            },
            lambda project, source_id: (
                project in {"project-a", "project-b"} and source_id == "document:manual"
            ),
        )
        os.chmod(transfer_socket, 0o660)
        transfer_thread = threading.Thread(target=transfer_server.serve_forever, daemon=True)
        transfer_thread.start()

        def receive_upload(text: str, project: str = "project-a") -> tuple[Path, str, int]:
            payload = text.encode("utf-8")
            digest = hashlib.sha256(payload).hexdigest()
            response = document_control.execute(
                ["upload", project, "document:manual", "Manual", "txt",
                 str(len(payload)), digest],
                stream=io.BytesIO(payload), socket_path=str(transfer_socket),
            )
            assert response["ok"] is True, response
            verified = document_transfer.inspect_upload(
                response["result"]["upload_id"], data_root=data_root,
            )
            return document_transfer.upload_path(verified, data_root=data_root), digest, len(payload)

        first_upload, first_hash, first_size = receive_upload("Первая редакция документа.\n")

        first = document_import.ingest_document(
            first_upload,
            project="project-a",
            source_id="document:manual",
            title="Manual",
            principal="owner-a",
            data_root=data_root,
        )
        assert first["version"] == 1
        assert first["original_sha256"] == first_hash
        assert first["original_size_bytes"] == first_size
        assert first["segments"] == 1
        first_object = data_root / "document-store" / first["storage_key"]
        assert hashlib.sha256(first_object.read_bytes()).hexdigest() == first_hash
        assert stat.S_IMODE(first_object.stat().st_mode) == 0o600

        replay = document_import.ingest_document(
            first_upload,
            project="project-a",
            source_id="document:manual",
            title="Manual",
            principal="owner-a",
            data_root=data_root,
        )
        assert replay["status"] == "idempotent"
        assert replay["version_id"] == first["version_id"]
        assert replay["extraction_id"] == first["extraction_id"]

        original_object = first_object.read_bytes()
        first_object.write_bytes(b"tampered immutable object")
        with pytest.raises(DocumentImportError) as object_mismatch:
            document_import.ingest_document(
                first_upload,
                project="project-a",
                source_id="document:manual",
                title="Manual",
                principal="owner-a",
                data_root=data_root,
            )
        assert object_mismatch.value.code == "STORAGE_OBJECT_MISMATCH"
        first_object.write_bytes(original_object)
        first_object.chmod(0o600)

        dry_upload, _dry_hash, _dry_size = receive_upload(
            "Кандидат новой редакции, только проверка.\n",
        )
        dry = document_import.ingest_document(
            dry_upload,
            project="project-a",
            source_id="document:manual",
            title="Manual",
            principal="owner-a",
            dry_run=True,
            data_root=data_root,
        )
        assert dry["status"] == "dry_run"
        assert dry["rollback_confirmed"] is True
        stored_objects_after_dry_run = list((data_root / "document-store").rglob("*.blob"))
        assert stored_objects_after_dry_run == [first_object]

        second_upload, second_hash, _second_size = receive_upload(
            "Вторая редакция документа.\n",
        )
        second = document_import.ingest_document(
            second_upload,
            project="project-a",
            source_id="document:manual",
            title="Manual",
            principal="owner-a",
            data_root=data_root,
        )
        assert second["version"] == 2
        assert second["original_sha256"] == second_hash

        project_b_upload, _project_b_hash, _project_b_size = receive_upload(
            "Первая редакция документа.\n", project="project-b",
        )
        same_bytes_other_project = document_import.ingest_document(
            project_b_upload,
            project="project-b",
            source_id="document:manual",
            title="Manual",
            principal="owner-a",
            data_root=data_root,
        )
        assert same_bytes_other_project["version"] == 1
        assert same_bytes_other_project["version_id"] != first["version_id"]
        assert same_bytes_other_project["storage_key"] != first["storage_key"]

        with psycopg.connect(dsn) as conn:
            # A missing historical status event remains visible and is
            # presented as `undetermined`, not silently omitted from search.
            conn.execute(
                "DELETE FROM document_status_events WHERE version_id=%s::uuid",
                (same_bytes_other_project["version_id"],),
            )
            missing_status = execute_search(
                conn,
                "Первая",
                project="project-b",
                vector=None,
                source="document",
                source_id="document:manual",
                document_status="undetermined",
                principal="owner-a",
            )["results"]
            assert len(missing_status) == 1
            assert missing_status[0]["document_status"] == "undetermined"

            current_results = execute_search(
                conn,
                "Вторая",
                project="project-a",
                vector=None,
                source="document",
                source_id="document:manual",
                document_status="undetermined",
                principal="owner-a",
            )["results"]
            assert len(current_results) == 1
            assert current_results[0]["document_version"] == 2
            assert current_results[0]["document_version_id"] == second["version_id"]
            assert current_results[0]["document_status"] == "undetermined"
            assert current_results[0]["locator"]["kind"] == "text"

            default_status_results = execute_search(
                conn,
                "Вторая",
                project="project-a",
                vector=None,
                source="document",
                source_id="document:manual",
                principal="owner-a",
            )["results"]
            assert len(default_status_results) == 1
            assert default_status_results[0]["document_status"] == "undetermined"
            assert execute_search(
                conn,
                "Вторая",
                project="project-a",
                vector=None,
                source="document",
                source_id="document:manual",
                document_status="approved",
                principal="owner-a",
            )["results"] == []

            # An explicit reviewer event changes the searchable status; it is
            # never inferred from upload, extraction, or embedding.
            conn.execute(
                "INSERT INTO document_status_events(version_id,status,changed_by) "
                "VALUES (%s::uuid,'proposal','owner-a')",
                (second["version_id"],),
            )
            proposal_results = execute_search(
                conn,
                "Вторая",
                project="project-a",
                vector=None,
                source="document",
                source_id="document:manual",
                document_status="proposal",
                principal="owner-a",
            )["results"]
            assert len(proposal_results) == 1
            assert proposal_results[0]["document_status"] == "proposal"
            assert execute_search(
                conn,
                "Вторая",
                project="project-a",
                vector=None,
                source="document",
                source_id="document:manual",
                principal="owner-a",
            )["results"][0]["document_status"] == "proposal"

            historical_results = execute_search(
                conn,
                "Первая",
                project="project-a",
                vector=None,
                source_id="document:manual",
                document_id=first["document_id"],
                document_version=1,
                principal="owner-a",
            )["results"]
            assert len(historical_results) == 1
            assert historical_results[0]["document_version"] == 1
            assert historical_results[0]["document_version_id"] == first["version_id"]

            foreign_results = execute_search(
                conn,
                "Вторая",
                project="project-a",
                vector=None,
                principal="owner-b",
            )["results"]
            assert foreign_results == []

        from kiber_analyst.project_catalog import ProjectAccessPolicy
        from kiber_analyst_mcp.config import MCPConfig
        from kiber_analyst_mcp.tools import ToolFailure, ToolService

        def reader_connection(_config):
            conn = psycopg.connect(dsn)
            conn.execute("SET ROLE knowledge_reader")
            conn.execute("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
            conn.commit()
            return conn

        empty_policy = ProjectAccessPolicy(
            version=2,
            installation_owner="installation-owner",
            control_principal="document-reader",
            delegated_principals=frozenset(),
            authorized_projects=frozenset(),
            legacy_project_owners={},
            legacy_project_delegations={},
            allow_project_create=False,
        )
        mcp = ToolService(
            MCPConfig(
                db_host="127.0.0.1", db_port=5433, db_name="knowledge",
                db_user="knowledge_reader", db_password="scratch-only",
                auth_token="a" * 64,
            ),
            connection_factory=reader_connection,
            principal_provider=lambda: "owner-a",
            policy_provider=lambda: empty_policy,
        )
        current_document = mcp.get_document(second["document_id"])
        assert current_document["document"]["source_id"] == "document:manual"
        assert current_document["document"]["project"] == "project-a"
        assert current_document["document"]["version"] == 2
        assert current_document["document"]["status"] == "proposal"
        assert current_document["segments"][0]["text"] == "Вторая редакция документа.\n"
        assert current_document["segments"][0]["locator"]["kind"] == "text"

        historical_document = mcp.get_document(
            first["document_id"], version=1, include_asr=False
        )
        assert historical_document["document"]["version"] == 1
        assert historical_document["segments"][0]["text"] == "Первая редакция документа.\n"
        citation = mcp.get_document_citation(
            first["document_id"], 1, historical_document["segments"][0]["segment_id"]
        )
        assert citation["quote"] == "Первая редакция документа.\n"
        assert citation["source_id"] == "document:manual"
        assert citation["version"] == 1
        assert citation["locator"]["kind"] == "text"

        from starlette.testclient import TestClient

        from kiber_analyst_mcp.server import create_app

        app = create_app(mcp.config, mcp)
        with TestClient(app, base_url="http://127.0.0.1:8765") as client:
            initialized = client.post(
                "/mcp",
                json={
                    "jsonrpc": "2.0", "id": 1, "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-03-26", "capabilities": {},
                        "clientInfo": {"name": "document-integration", "version": "1"},
                    },
                },
                headers={
                    "Authorization": f"Bearer {mcp.config.auth_token}",
                    "Accept": "application/json, text/event-stream",
                },
            )
            assert initialized.status_code == 200
            listed_tools = client.post(
                "/mcp",
                json={"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
                headers={
                    "Authorization": f"Bearer {mcp.config.auth_token}",
                    "Accept": "application/json, text/event-stream",
                },
            )
            assert listed_tools.status_code == 200
            assert "get_document_citation" in {
                item["name"] for item in listed_tools.json()["result"]["tools"]
            }
            citation_call = client.post(
                "/mcp",
                json={
                    "jsonrpc": "2.0", "id": 3, "method": "tools/call",
                    "params": {
                        "name": "get_document_citation",
                        "arguments": {
                            "document_id": first["document_id"],
                            "version": 1,
                            "segment_id": citation["segment_id"],
                        },
                    },
                },
                headers={
                    "Authorization": f"Bearer {mcp.config.auth_token}",
                    "Accept": "application/json, text/event-stream",
                },
            )
            assert citation_call.status_code == 200
            rpc_result = citation_call.json()["result"]
            assert rpc_result["isError"] is False
            assert rpc_result["structuredContent"]["quote"] == "Первая редакция документа.\n"

        # Approval is an explicit separate human action, after which status
        # filtering selects the approved version without changing its text.
        with psycopg.connect(dsn) as conn:
            conn.execute(
                "INSERT INTO document_status_events(version_id,status,changed_by) "
                "VALUES (%s::uuid,'approved','owner-a')",
                (second["version_id"],),
            )
            approved_results = execute_search(
                conn,
                "Вторая",
                project="project-a",
                vector=None,
                source="document",
                source_id="document:manual",
                document_status="approved",
                principal="owner-a",
            )["results"]
            assert len(approved_results) == 1
            assert approved_results[0]["document_status"] == "approved"
            assert execute_search(
                conn,
                "Вторая",
                project="project-a",
                vector=None,
                source="document",
                source_id="document:manual",
                document_status="proposal",
                principal="owner-a",
            )["results"] == []

        from kiber_analyst import document_embed
        from kiber_analyst.document_embed import embed_document

        monkeypatch.setattr(document_embed, "_connect", app_connection)
        monkeypatch.setattr(document_embed, "_required_env", lambda _path: {})
        monkeypatch.setattr(document_embed, "read_project_access_policy", lambda _path: None)

        embedded_inputs: list[str] = []

        def embed_batch(texts: list[str]):
            embedded_inputs.extend(texts)
            return [[0.0] * 1536 for _ in texts], None

        denied_embedding_calls: list[list[str]] = []
        from kiber_analyst.errors import EmbedError

        with pytest.raises(EmbedError, match="access was denied"):
            embed_document(
                "document:manual", project="project-a", principal="owner-b",
                embedding_call=lambda texts: denied_embedding_calls.append(texts) or ([], None),
            )
        assert denied_embedding_calls == []

        embedded_current = embed_document(
            "document:manual", project="project-a", principal="owner-a",
            embedding_call=embed_batch,
        )
        assert embedded_current["status"] == "complete"
        assert embedded_current["version"] == 2
        assert embedded_current["inserted"] == 1
        assert embedded_inputs == ["Вторая редакция документа.\n"]
        repeated_embedding = embed_document(
            "document:manual", project="project-a", version=2,
            principal="owner-a",
            embedding_call=embed_batch,
        )
        assert repeated_embedding["inserted"] == 0
        assert repeated_embedding["skipped_existing"] == 1
        embedded_historical = embed_document(
            "document:manual", project="project-a", version=1,
            principal="owner-a",
            embedding_call=embed_batch,
        )
        assert embedded_historical["inserted"] == 1
        assert embedded_historical["version"] == 1

        overview = document_embed.document_source_overview(
            "document:manual", project="project-a", principal="owner-a",
        )
        assert overview["current_version"] == 2
        assert [item["version"] for item in overview["versions"]] == [2, 1]
        assert overview["versions"][0]["original_sha256"] == second_hash
        assert overview["versions"][0]["original_size_bytes"] == len(
            "Вторая редакция документа.\n".encode("utf-8")
        )
        assert overview["versions"][0]["embeddings"] == 1
        assert overview["versions"][0]["nonempty_without_embeddings"] == 0
        assert all("storage_key" not in item for item in overview["versions"])
        with pytest.raises(EmbedError, match="access was denied"):
            document_embed.document_source_overview(
                "document:manual", project="project-a", principal="owner-b",
            )

        third_upload, _third_hash, _third_size = receive_upload(
            "Третья редакция документа.\n",
        )
        third = document_import.ingest_document(
            third_upload,
            project="project-a",
            source_id="document:manual",
            title="Manual",
            principal="owner-a",
            data_root=data_root,
        )
        assert third["version"] == 3

        def revoke_during_provider(texts: list[str]):
            with psycopg.connect(dsn) as revoke_conn:
                revoke_conn.execute(
                    "DELETE FROM project_access WHERE principal='owner-a' "
                    "AND project_id='00000000-0000-0000-0000-000000000101'"
                )
            return [[0.0] * 1536 for _ in texts], None

        with pytest.raises(EmbedError, match="access was denied"):
            embed_document(
                "document:manual", project="project-a", principal="owner-a",
                version=3, embedding_call=revoke_during_provider,
            )
        with psycopg.connect(dsn) as conn:
            assert conn.execute(
                "SELECT count(*) FROM embeddings e JOIN document_segments ds "
                "ON e.owner_id=ds.id::text WHERE ds.extraction_id=%s::uuid",
                (third["extraction_id"],),
            ).fetchone()[0] == 0
            conn.execute(
                "INSERT INTO project_access(project_id,principal,role,grant_source) "
                "VALUES('00000000-0000-0000-0000-000000000101','owner-a','manager','delegation')"
            )
        resumed_after_regrant = embed_document(
            "document:manual", project="project-a", principal="owner-a",
            version=3, embedding_call=embed_batch,
        )
        assert resumed_after_regrant["status"] == "complete"
        assert resumed_after_regrant["inserted"] == 1
        with psycopg.connect(dsn) as conn:
            stale_vector_results = execute_search(
                conn,
                "Вторая",
                project="project-a",
                vector=[0.0] * 1536,
                source="document",
                source_id="document:manual",
                principal="owner-a",
            )["results"]
            historical_vector_results = execute_search(
                conn,
                "Вторая",
                project="project-a",
                vector=[0.0] * 1536,
                source="document",
                source_id="document:manual",
                document_version=2,
                principal="owner-a",
            )["results"]
            assert [item["document_version"] for item in stale_vector_results] == [3]
            assert stale_vector_results[0]["document_version_id"] == third["version_id"]
            assert len(historical_vector_results) == 1
            assert historical_vector_results[0]["document_version"] == 2

        denied_mcp = ToolService(
            mcp.config,
            connection_factory=reader_connection,
            principal_provider=lambda: "owner-b",
            policy_provider=lambda: empty_policy,
        )
        with pytest.raises(ToolFailure) as denied_document:
            denied_mcp.get_document(first["document_id"])
        assert denied_document.value.code == "not_found"
        with pytest.raises(ToolFailure) as denied_citation:
            denied_mcp.get_document_citation(
                first["document_id"], 1, historical_document["segments"][0]["segment_id"]
            )
        assert denied_citation.value.code == "not_found"

        with pytest.raises(DocumentImportError) as denied:
            document_import.ingest_document(
                first_upload,
                project="project-foreign",
                source_id="document:manual",
                title="Manual",
                principal="owner-a",
                data_root=data_root,
            )
        assert denied.value.code == "PROJECT_NOT_ALLOWED"

        with psycopg.connect(dsn) as conn:
            assert conn.execute("SELECT count(*) FROM sources WHERE kind='document'").fetchone()[0] == 2
            assert conn.execute("SELECT count(*) FROM documents WHERE meta->>'kiber_document'='true'").fetchone()[0] == 2
            assert conn.execute("SELECT count(*) FROM document_versions").fetchone()[0] == 4
            assert conn.execute("SELECT count(*) FROM document_extractions").fetchone()[0] == 4
            assert conn.execute("SELECT count(*) FROM document_status_events").fetchone()[0] == 5
            assert conn.execute(
                "SELECT version_number FROM document_versions v JOIN documents d ON d.id=v.document_id "
                "JOIN sources s ON s.id=d.source_id JOIN projects p ON p.id=s.project_id "
                "WHERE p.slug='project-a' AND s.external_id='manual' ORDER BY version_number"
            ).fetchall() == [(1,), (2,), (3,)]
            assert conn.execute(
                "SELECT v.version_number FROM document_heads h "
                "JOIN document_versions v ON v.id=h.version_id "
                "JOIN documents d ON d.id=h.document_id JOIN sources s ON s.id=d.source_id "
                "JOIN projects p ON p.id=s.project_id WHERE p.slug='project-a'"
            ).fetchone() == (3,)
            assert conn.execute("SELECT count(*) FROM project_access").fetchone()[0] == 3
    finally:
        if transfer_server is not None:
            transfer_server.shutdown()
            transfer_server.server_close()
        if transfer_thread is not None:
            transfer_thread.join(timeout=3)
        if 'transfer_socket' in locals():
            transfer_socket.unlink(missing_ok=True)
        if database_created:
            admin.execute("DROP DATABASE IF EXISTS knowledge WITH (FORCE)")
            for role in ("knowledge_reader", "knowledge_app", "knowledge_owner"):
                admin.execute(f'DROP ROLE IF EXISTS "{role}"')
        admin.close()
