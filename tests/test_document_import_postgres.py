from __future__ import annotations

import hashlib
import io
import os
import stat
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from kiber_analyst import broker, document_control, document_import, document_transfer
from kiber_analyst.document_import import DocumentImportError
from kiber_analyst.document_sandbox import MAX_WORKER_FILE_BYTES
from kiber_analyst.migrate import run_migrations
from kiber_analyst.search_core import execute_search

ROOT = Path(__file__).parents[1]
BASELINE_SQL = ROOT / "tests/fixtures/migration_runner_baseline.sql"
ADMIN_DSN = os.environ.get("KIBER_ANALYST_MIGRATION_TEST_ADMIN_DSN")
TEST_STORAGE_LIMIT_BYTES = max(
    4_000_000_000, 3 * MAX_WORKER_FILE_BYTES + 16 * 1024 * 1024,
)
pytestmark = [
    pytest.mark.skipif(
        not ADMIN_DSN,
        reason="set KIBER_ANALYST_MIGRATION_TEST_ADMIN_DSN for disposable PostgreSQL",
    ),
    pytest.mark.usefixtures("loopback_postgres_driver"),
    pytest.mark.usefixtures("synthetic_document_parser"),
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
        assert migrated["applied"][-1] == "0011_markdown_extractions"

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
                "('00000000-0000-0000-0000-000000000102','owner-b','owner','delegation'),"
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
        from kiber_analyst import document_embed

        monkeypatch.setattr(document_embed, "_connect", app_connection)
        monkeypatch.setattr(document_embed, "_required_env", lambda _path: {})
        monkeypatch.setattr(document_embed, "read_project_access_policy", lambda _path: None)

        data_root = tmp_path / "private-data"
        data_root.mkdir(mode=0o700)
        transfer_socket = tmp_path / "document-transfer.sock"
        transfer_server = document_transfer._Server(
            str(transfer_socket),
            {
                "version": 1, "socket_path": str(transfer_socket),
                "data_root": str(data_root), "broker_socket": str(tmp_path / "broker.sock"),
                "allowed_uids": [os.getuid()], "socket_gid": os.getgid(),
                "storage_limit_bytes": TEST_STORAGE_LIMIT_BYTES, "min_free_bytes": 0,
            },
            lambda project, source_id: (
                project in {"project-a", "project-b"} and source_id.startswith("document:")
            ),
        )
        os.chmod(transfer_socket, 0o660)
        transfer_thread = threading.Thread(target=transfer_server.serve_forever, daemon=True)
        transfer_thread.start()

        def receive_upload(
            text: str, project: str = "project-a", source_id: str = "document:manual",
            title: str = "Manual",
        ) -> tuple[Path, str, int]:
            payload = text.encode("utf-8")
            digest = hashlib.sha256(payload).hexdigest()
            response = document_control.execute(
                ["upload", project, source_id, title, "txt",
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
            principal="owner-b",
            data_root=data_root,
        )
        assert same_bytes_other_project["version"] == 1
        assert same_bytes_other_project["version_id"] != first["version_id"]
        assert same_bytes_other_project["storage_key"] != first["storage_key"]

        parallel_text = "Concurrent shared payload for separate owners.\n"
        upload_a, _parallel_hash_a, _parallel_size_a = receive_upload(
            parallel_text, project="project-a", source_id="document:parallel",
            title="Parallel",
        )
        upload_b, _parallel_hash_b, _parallel_size_b = receive_upload(
            parallel_text, project="project-b", source_id="document:parallel",
            title="Parallel",
        )
        barrier = threading.Barrier(2)

        def import_parallel(upload: Path, project: str, principal: str) -> dict:
            barrier.wait(timeout=10)
            return document_import.ingest_document(
                upload, project=project, source_id="document:parallel", title="Parallel",
                principal=principal, data_root=data_root,
            )

        with ThreadPoolExecutor(max_workers=2) as executor:
            future_a = executor.submit(import_parallel, upload_a, "project-a", "owner-a")
            future_b = executor.submit(import_parallel, upload_b, "project-b", "owner-b")
            parallel_a = future_a.result(timeout=60)
            parallel_b = future_b.result(timeout=60)
        assert parallel_a["version"] == parallel_b["version"] == 1
        assert parallel_a["document_id"] != parallel_b["document_id"]
        assert parallel_a["version_id"] != parallel_b["version_id"]
        assert parallel_a["storage_key"] != parallel_b["storage_key"]
        assert document_import.ingest_document(
            upload_a, project="project-a", source_id="document:parallel",
            title="Parallel", principal="owner-a", data_root=data_root,
        )["status"] == "idempotent"
        assert document_import.ingest_document(
            upload_b, project="project-b", source_id="document:parallel",
            title="Parallel", principal="owner-b", data_root=data_root,
        )["status"] == "idempotent"

        from kiber_analyst.document_embed import embed_document

        def shared_embedding_call(texts: list[str]):
            return [[0.0] * 1536 for _ in texts], None

        embedded_a = embed_document(
            "document:parallel", project="project-a", principal="owner-a",
            embedding_call=shared_embedding_call,
        )
        embedded_b = embed_document(
            "document:parallel", project="project-b", principal="owner-b",
            embedding_call=shared_embedding_call,
        )
        assert embedded_a["inserted"] == embedded_b["inserted"] == 1
        repeated_a = embed_document(
            "document:parallel", project="project-a", principal="owner-a",
            embedding_call=shared_embedding_call,
        )
        repeated_b = embed_document(
            "document:parallel", project="project-b", principal="owner-b",
            embedding_call=shared_embedding_call,
        )
        assert repeated_a["inserted"] == repeated_b["inserted"] == 0

        with psycopg.connect(dsn) as conn:
            def parallel_search(project: str, principal: str) -> list[dict]:
                return execute_search(
                    conn, "Concurrent shared payload", project=project, vector=None,
                    source="document", source_id="document:parallel", principal=principal,
                )["results"]

            results_a_before_revoke = parallel_search("project-a", "owner-a")
            results_b_before_revoke = parallel_search("project-b", "owner-b")
            assert len(results_a_before_revoke) == len(results_b_before_revoke) == 1
            assert results_a_before_revoke[0]["segment_id"] != results_b_before_revoke[0]["segment_id"]
            conn.execute(
                "DELETE FROM project_access WHERE principal='owner-a' "
                "AND project_id='00000000-0000-0000-0000-000000000101'"
            )
            assert parallel_search("project-a", "owner-a") == []
            assert parallel_search("project-b", "owner-b") == results_b_before_revoke
            assert conn.execute(
                "SELECT count(*) FROM embeddings e JOIN document_segments ds "
                "ON e.owner_id=ds.id::text JOIN document_extractions x ON x.id=ds.extraction_id "
                "JOIN document_versions v ON v.id=x.version_id "
                "JOIN documents d ON d.id=v.document_id JOIN sources s ON s.id=d.source_id "
                "JOIN projects p ON p.id=s.project_id WHERE s.external_id='parallel' "
                "AND e.owner_table='document_segments' AND p.slug='project-b'"
            ).fetchone()[0] == 1
            conn.execute(
                "INSERT INTO project_access(project_id,principal,role,grant_source) "
                "VALUES('00000000-0000-0000-0000-000000000101','owner-a','owner','delegation')"
            )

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
            principal="owner-b",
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
            embeddings_before_reactivation = conn.execute(
                "SELECT count(*) FROM embeddings"
            ).fetchone()[0]
            current_before_dry_reactivation = conn.execute(
                "SELECT version_id FROM document_heads h JOIN documents d ON d.id=h.document_id "
                "JOIN sources s ON s.id=d.source_id JOIN projects p ON p.id=s.project_id "
                "WHERE s.external_id='manual' AND p.slug='project-a'"
            ).fetchone()[0]
        dry_reactivation = document_import.ingest_document(
            first_upload,
            project="project-a",
            source_id="document:manual",
            title="Manual",
            principal="owner-a",
            dry_run=True,
            data_root=data_root,
        )
        assert dry_reactivation["status"] == "dry_run"
        assert dry_reactivation["would_reactivate"] is True
        with psycopg.connect(dsn) as conn:
            assert conn.execute(
                "SELECT version_id FROM document_heads h JOIN documents d ON d.id=h.document_id "
                "JOIN sources s ON s.id=d.source_id JOIN projects p ON p.id=s.project_id "
                "WHERE s.external_id='manual' AND p.slug='project-a'"
            ).fetchone()[0] == current_before_dry_reactivation
        reactivated_a = document_import.ingest_document(
            first_upload,
            project="project-a",
            source_id="document:manual",
            title="Manual",
            principal="owner-a",
            data_root=data_root,
        )
        assert reactivated_a["status"] == "reactivated"
        assert reactivated_a["reactivated"] is True
        assert reactivated_a["version_id"] == first["version_id"]
        assert reactivated_a["extraction_id"] == first["extraction_id"]
        reactivated_replay = document_import.ingest_document(
            first_upload,
            project="project-a",
            source_id="document:manual",
            title="Manual",
            principal="owner-a",
            data_root=data_root,
        )
        assert reactivated_replay["status"] == "idempotent"
        assert reactivated_replay["version_id"] == first["version_id"]

        with psycopg.connect(dsn) as conn:
            assert conn.execute("SELECT count(*) FROM sources WHERE kind='document'").fetchone()[0] == 4
            assert conn.execute("SELECT count(*) FROM documents WHERE meta->>'kiber_document'='true'").fetchone()[0] == 4
            assert conn.execute("SELECT count(*) FROM document_versions").fetchone()[0] == 6
            assert conn.execute("SELECT count(*) FROM document_extractions").fetchone()[0] == 6
            assert conn.execute("SELECT count(*) FROM document_status_events").fetchone()[0] == 7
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
            ).fetchone() == (1,)
            assert conn.execute("SELECT count(*) FROM embeddings").fetchone()[0] == (
                embeddings_before_reactivation
            )
            assert conn.execute("SELECT count(*) FROM project_access").fetchone()[0] == 4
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


def _synthetic_pdf(text: str) -> bytes:
    stream = f"BT /F1 12 Tf 72 720 Td ({text}) Tj ET".encode("ascii")
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
        b"/Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
        b"<< /Length " + str(len(stream)).encode("ascii") + b" >>\nstream\n"
        + stream + b"\nendstream",
    ]
    result = bytearray(b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n")
    offsets = [0]
    for number, content in enumerate(objects, start=1):
        offsets.append(len(result))
        result.extend(f"{number} 0 obj\n".encode("ascii") + content + b"\nendobj\n")
    xref_offset = len(result)
    result.extend(f"xref\n0 {len(offsets)}\n0000000000 65535 f \n".encode("ascii"))
    for offset in offsets[1:]:
        result.extend(f"{offset:010d} 00000 n \n".encode("ascii"))
    result.extend(
        f"trailer\n<< /Size {len(offsets)} /Root 1 0 R >>\n"
        f"startxref\n{xref_offset}\n%%EOF\n".encode("ascii")
    )
    return bytes(result)


def _synthetic_blank_pdf() -> bytes:
    pypdf = pytest.importorskip("pypdf")
    writer = pypdf.PdfWriter()
    writer.add_blank_page(width=612, height=792)
    result = io.BytesIO()
    writer.write(result)
    return result.getvalue()


def test_markdown_pdf_and_docx_full_import_search_and_citation_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    psycopg = pytest.importorskip("psycopg")
    from docx import Document as DocxDocument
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

        with psycopg.connect(dsn) as conn:
            conn.execute(
                "INSERT INTO projects(id,slug,title) VALUES "
                "('00000000-0000-0000-0000-000000000111','format-project','Format project')"
            )
            conn.execute(
                "INSERT INTO project_access(project_id,principal,role,grant_source) VALUES "
                "('00000000-0000-0000-0000-000000000111','format-owner','owner','delegation')"
            )

        def app_connection(_config):
            conn = psycopg.connect(dsn)
            conn.execute("SET ROLE knowledge_app")
            conn.commit()
            return conn

        monkeypatch.setattr(document_import, "_connect", app_connection)
        monkeypatch.setattr(document_import, "_required_env", lambda _path: {})
        monkeypatch.setattr(document_import, "read_project_access_policy", lambda _path: None)
        from kiber_analyst import document_embed
        monkeypatch.setattr(document_embed, "_connect", app_connection)
        monkeypatch.setattr(document_embed, "_required_env", lambda _path: {})
        monkeypatch.setattr(document_embed, "read_project_access_policy", lambda _path: None)

        data_root = tmp_path / "format-data"
        data_root.mkdir(mode=0o700)
        transfer_socket = tmp_path / "format-transfer.sock"
        transfer_server = document_transfer._Server(
            str(transfer_socket),
            {
                "version": 1, "socket_path": str(transfer_socket),
                "data_root": str(data_root), "broker_socket": str(tmp_path / "broker.sock"),
                "allowed_uids": [os.getuid()], "socket_gid": os.getgid(),
                "storage_limit_bytes": TEST_STORAGE_LIMIT_BYTES, "min_free_bytes": 0,
            },
            lambda project, source_id: (
                project == "format-project" and source_id.startswith("document:")
            ),
        )
        os.chmod(transfer_socket, 0o660)
        transfer_thread = threading.Thread(target=transfer_server.serve_forever, daemon=True)
        transfer_thread.start()

        docx_stream = io.BytesIO()
        docx_document = DocxDocument()
        docx_document.add_paragraph("DocxQuasar searchable body")
        docx_document.add_table(rows=1, cols=1).cell(0, 0).text = "TableLocator"
        docx_document.save(docx_stream)
        payloads = [
            ("markdown", "md", b"# Empty section\n\n## Details\nMarkdownQuasar searchable body\n"),
            ("pdf", "pdf", _synthetic_pdf("PdfQuasar searchable body")),
            ("docx", "docx", docx_stream.getvalue()),
        ]
        from kiber_analyst.document_embed import embed_document

        def embed_batch(texts: list[str]):
            return [[0.0] * 1536 for _ in texts], len(texts)

        for slug, extension, payload in payloads:
            source_id = f"document:{slug}"
            digest = hashlib.sha256(payload).hexdigest()
            uploaded = document_control.execute(
                ["upload", "format-project", source_id, slug.title(), extension,
                 str(len(payload)), digest],
                stream=io.BytesIO(payload), socket_path=str(transfer_socket),
            )
            assert uploaded["ok"] is True, uploaded
            staged = document_transfer.inspect_upload(
                uploaded["result"]["upload_id"], data_root=data_root,
            )
            staged_path = document_transfer.upload_path(staged, data_root=data_root)
            if slug == "markdown":
                from kiber_analyst.document_quota import publish_policy

                publish_policy(
                    data_root,
                    storage_limit_bytes=MAX_WORKER_FILE_BYTES + len(payload) * 2 - 1,
                    min_free_bytes=0,
                )
                with pytest.raises(DocumentImportError) as no_workspace_budget:
                    document_import.ingest_document(
                        staged_path, project="format-project", source_id=source_id,
                        title=slug.title(), principal="format-owner", data_root=data_root,
                    )
                assert no_workspace_budget.value.code == "DOCUMENT_STORAGE_QUOTA_EXCEEDED"
                assert staged_path.read_bytes() == payload
                work_root = data_root / "document-work"
                assert not work_root.exists() or not any(work_root.iterdir())
                with psycopg.connect(dsn) as conn:
                    assert conn.execute(
                        "SELECT count(*) FROM sources WHERE kind='document'"
                    ).fetchone()[0] == 0

                publish_policy(
                    data_root,
                    storage_limit_bytes=MAX_WORKER_FILE_BYTES + len(payload) * 3 - 1,
                    min_free_bytes=0,
                )
                with pytest.raises(DocumentImportError) as no_copy_budget:
                    document_import.ingest_document(
                        staged_path, project="format-project", source_id=source_id,
                        title=slug.title(), principal="format-owner", data_root=data_root,
                    )
                assert no_copy_budget.value.code == "DOCUMENT_STORAGE_QUOTA_EXCEEDED"
                assert staged_path.read_bytes() == payload
                assert not list((data_root / "document-store").rglob("*.blob"))
                assert not work_root.exists() or not any(work_root.iterdir())
                with psycopg.connect(dsn) as conn:
                    assert conn.execute(
                        "SELECT count(*) FROM sources WHERE kind='document'"
                    ).fetchone()[0] == 0
                publish_policy(
                    data_root, storage_limit_bytes=TEST_STORAGE_LIMIT_BYTES, min_free_bytes=0,
                )
            dry_run = document_import.ingest_document(
                staged_path, project="format-project", source_id=source_id,
                title=slug.title(), principal="format-owner", dry_run=True,
                data_root=data_root,
            )
            assert dry_run["status"] == "dry_run"
            assert dry_run["rollback_confirmed"] is True
            imported = document_import.ingest_document(
                staged_path, project="format-project", source_id=source_id,
                title=slug.title(), principal="format-owner", data_root=data_root,
            )
            assert imported["extraction_status"] == "complete"
            stored = data_root / "document-store" / imported["storage_key"]
            assert hashlib.sha256(stored.read_bytes()).hexdigest() == digest
            vectors = embed_document(
                source_id, project="format-project", principal="format-owner",
                embedding_call=embed_batch,
            )
            assert vectors["status"] == "complete"
            assert vectors["inserted"] >= 1
            query = f"{slug.title()}Quasar"
            with psycopg.connect(dsn) as conn:
                results = execute_search(
                    conn, query, project="format-project", vector=None,
                    source="document", source_id=source_id, principal="format-owner",
                )["results"]
            assert results, (slug, query)
            segment = next(item for item in results if "Quasar" in item["text"])
            assert segment["locator"]

            from kiber_analyst.project_catalog import ProjectAccessPolicy
            from kiber_analyst_mcp.config import MCPConfig
            from kiber_analyst_mcp.tools import ToolService

            def reader_connection(_config):
                conn = psycopg.connect(dsn)
                conn.execute("SET ROLE knowledge_reader")
                conn.execute("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
                conn.commit()
                return conn

            policy = ProjectAccessPolicy(
                version=2, installation_owner="format-owner", control_principal="format-owner",
                delegated_principals=frozenset(), authorized_projects=frozenset(),
                legacy_project_owners={}, legacy_project_delegations={}, allow_project_create=False,
            )
            mcp = ToolService(
                MCPConfig(
                    db_host="127.0.0.1", db_port=5433, db_name="knowledge",
                    db_user="knowledge_reader", db_password="scratch-only", auth_token="b" * 64,
                ),
                connection_factory=reader_connection,
                principal_provider=lambda: "format-owner",
                policy_provider=lambda: policy,
            )
            document = mcp.get_document(imported["document_id"])
            citation = mcp.get_document_citation(
                imported["document_id"], imported["version"], segment["segment_id"],
            )
            assert document["document"]["source_id"] == source_id
            assert citation["source_id"] == source_id
            assert "Quasar" in citation["quote"]
            assert citation["locator"] == segment["locator"]

        # A scan-only PDF remains a partial result through the same restricted
        # job-status route; it is never reported as a completed extraction.
        blank_payload = _synthetic_blank_pdf()
        blank_source_id = "document:scanned"
        blank_digest = hashlib.sha256(blank_payload).hexdigest()
        blank_upload = document_control.execute(
            ["upload", "format-project", blank_source_id, "Scanned", "pdf",
             str(len(blank_payload)), blank_digest],
            stream=io.BytesIO(blank_payload), socket_path=str(transfer_socket),
        )
        assert blank_upload["ok"] is True, blank_upload
        blank_verified = document_transfer.inspect_upload(
            blank_upload["result"]["upload_id"], data_root=data_root,
        )
        blank_path = document_transfer.upload_path(blank_verified, data_root=data_root)
        blank_dry_run = document_import.ingest_document(
            blank_path, project="format-project", source_id=blank_source_id,
            title="Scanned", principal="format-owner", dry_run=True, data_root=data_root,
        )
        assert blank_dry_run["status"] == "dry_run"
        assert blank_dry_run["extraction_status"] == "partial"
        assert blank_dry_run["rollback_confirmed"] is True
        assert blank_dry_run["incomplete"] == [{"reason": "no_text_layer", "page": 1}]
        blank_import = document_import.ingest_document(
            blank_path, project="format-project", source_id=blank_source_id,
            title="Scanned", principal="format-owner", data_root=data_root,
        )
        assert blank_import["status"] == "partial"
        assert blank_import["extraction_status"] == "partial"
        assert blank_import["incomplete"] == [{"reason": "no_text_layer", "page": 1}]

        blank_upload_record = {
            "version": 1,
            "upload_id": blank_upload["result"]["upload_id"],
            "project": "format-project",
            "source_id": blank_source_id,
            "title": "Scanned",
            "extension": "pdf",
            "size_bytes": len(blank_payload),
            "sha256": blank_digest,
            "created_at": 1_800_000_000,
            "staged": True,
        }
        blank_job_id = "00000000-0000-4000-8000-000000000211"
        job_results: dict[str, dict] = {}

        def broker_api(action: str, **kwargs):
            if action == "project-catalog":
                return {"projects": [{"slug": "format-project"}]}
            if action == "document-upload-overview":
                assert kwargs["upload_id"] == blank_upload_record["upload_id"]
                return blank_upload_record
            if action == "status":
                return {"state": "failed", "progress": {"completed": 0, "total": 1}}
            if action == "result":
                return job_results[kwargs["job_id"]]
            raise AssertionError(action)

        def broker_submit(_argv, *, idempotency_key: str):
            assert idempotency_key
            job_results[blank_job_id] = {
                "state": "failed",
                "status": "partial",
                "dry_run": False,
                "rollback_confirmed": None,
                "extraction_status": blank_import["extraction_status"],
                "incomplete": blank_import["incomplete"],
                "incomplete_count": blank_import["incomplete_count"],
                "error": {"category": "document_extraction_partial",
                          "code": "DOCUMENT_EXTRACTION_PARTIAL"},
            }
            return {"job_id": blank_job_id}

        broker_root = tmp_path / "format-broker"
        broker_root.mkdir(mode=0o700)
        (broker_root / "broker").mkdir(mode=0o700)
        broker_app = broker.Broker(
            broker_root, {}, broker_api, broker_submit,
            authorized_projects={"format-project"},
        )
        try:
            request = broker_app.handle(
                "format-owner", "document-import", blank_upload_record["upload_id"],
            )
            status = broker_app.safe_job_status("format-owner", request["request_id"])
            assert status["status"] == "partial"
            assert status["worker_state"] == "failed"
            assert status["error_code"] == "DOCUMENT_EXTRACTION_PARTIAL"
            assert status["incomplete"] == [{"reason": "no_text_layer", "page": 1}]
        finally:
            broker_app.db.close()

        with psycopg.connect(dsn) as conn:
            assert conn.execute("SELECT count(*) FROM sources WHERE kind='document'").fetchone()[0] == 4
            assert conn.execute("SELECT count(*) FROM document_versions").fetchone()[0] == 4
            assert conn.execute("SELECT count(*) FROM document_extractions").fetchone()[0] == 4
    finally:
        if transfer_server is not None:
            transfer_server.shutdown()
            transfer_server.server_close()
        if transfer_thread is not None:
            transfer_thread.join(timeout=3)
        if "transfer_socket" in locals():
            transfer_socket.unlink(missing_ok=True)
        if database_created:
            admin.execute("DROP DATABASE IF EXISTS knowledge WITH (FORCE)")
            for role in ("knowledge_reader", "knowledge_app", "knowledge_owner"):
                admin.execute(f'DROP ROLE IF EXISTS "{role}"')
        admin.close()
