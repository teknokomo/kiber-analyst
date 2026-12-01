from __future__ import annotations

import hashlib
import json
import os
import secrets
import shutil
from pathlib import Path

import pytest

from kiber_analyst.migrate import (
    BASELINE_VERSION,
    LOCK_KEY,
    MigrationError,
    load_catalog,
    run_migrations,
)

ROOT = Path(__file__).parents[1]
BASELINE_SQL = ROOT / "tests/fixtures/migration_runner_baseline.sql"
MIGRATIONS = ROOT / "migrations"
ADMIN_DSN = os.environ.get("KIBER_ANALYST_MIGRATION_TEST_ADMIN_DSN")
pytestmark = [
    pytest.mark.skipif(
        not ADMIN_DSN,
        reason="set KIBER_ANALYST_MIGRATION_TEST_ADMIN_DSN for an isolated disposable PostgreSQL service",
    ),
    pytest.mark.usefixtures("loopback_postgres_driver"),
]


def test_runner_dry_run_target_full_lock_and_atomic_rollback(tmp_path: Path) -> None:
    psycopg = pytest.importorskip("psycopg")
    from psycopg import sql
    from psycopg.conninfo import conninfo_to_dict, make_conninfo

    assert ADMIN_DSN is not None
    admin_info = conninfo_to_dict(ADMIN_DSN)
    assert admin_info.get("host") in {"127.0.0.1", "localhost", "::1"}, (
        "migration integration tests only accept a loopback PostgreSQL host"
    )
    assert admin_info.get("dbname", "postgres") == "postgres"

    admin = psycopg.connect(ADMIN_DSN, autocommit=True)
    created_database = False
    created_roles = False
    try:
        if admin.execute("SELECT 1 FROM pg_database WHERE datname='knowledge'").fetchone():
            pytest.fail("refusing to use an existing database named knowledge")
        existing_roles = admin.execute(
            "SELECT rolname FROM pg_roles WHERE rolname IN "
            "('knowledge_owner','knowledge_app','knowledge_reader')"
        ).fetchall()
        if existing_roles:
            pytest.fail("refusing to use pre-existing knowledge roles")

        admin.execute("CREATE DATABASE knowledge")
        created_database = True
        created_roles = True
        dsn = make_conninfo(ADMIN_DSN, dbname="knowledge")
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(BASELINE_SQL.read_text(encoding="utf-8"))
            conn.execute(
                """INSERT INTO projects(slug,title,meta) VALUES
                   ('owned-old','Owned old',
                    '{"kiber_control_owner":"install-owner","kiber_control_creator":"control-agent"}'),
                   ('transport-owner-old','Transport owner old',
                    '{"kiber_control_owner":"client","kiber_control_creator":"client"}'),
                   ('unassigned-old','Unassigned old','{}')"""
            )
            assert conn.execute("SELECT version FROM schema_migrations").fetchall() == [
                (BASELINE_VERSION,)
            ]

        dry = run_migrations(dsn, dry_run=True)
        assert dry["status"] == "dry_run"
        assert dry["pending"] == list(load_catalog().versions[1:])
        assert dry["checksums_verified"]["0006_external_discussions"] == (
            "a6150d72bd154b95119ba2c4ab175bf0ab6a392a9898c8cbaf206b5ff616befa"
        )
        assert "0008_external_check_constraints" in dry["pending"]
        assert "0009_project_access" in dry["pending"]
        assert "0010_document_revisions" in dry["pending"]
        assert "0011_markdown_extractions" in dry["pending"]
        with psycopg.connect(dsn) as conn:
            assert conn.execute(
                "SELECT to_regclass('public.snapshots'), to_regclass('public.asr_runs')"
            ).fetchone() == (None, None)
            assert conn.execute("SELECT count(*) FROM schema_migrations").fetchone()[0] == 1

        targeted = run_migrations(dsn, target="0003_asr")
        assert targeted["newly_applied"] == ["0002_telegram", "0003_asr"]
        with pytest.raises(MigrationError, match="TARGET_BEHIND_LEDGER"):
            run_migrations(dsn, target="0002_telegram")

        through_services = run_migrations(dsn, target="0005_telegram_services")
        assert through_services["newly_applied"] == [
            "0004_mcp_reader",
            "0005_telegram_services",
        ]
        completed = run_migrations(dsn)
        assert completed["newly_applied"] == [
            "0006_external_discussions",
            "0007_segments_tsv_generated",
            "0008_external_check_constraints",
            "0009_project_access",
            "0010_document_revisions",
            "0011_markdown_extractions",
        ]
        with psycopg.connect(dsn) as conn:
            ledger = [
                row[0]
                for row in conn.execute(
                    "SELECT version FROM schema_migrations ORDER BY version"
                ).fetchall()
            ]
            assert ledger == list(load_catalog().versions)
            assert conn.execute(
                "SELECT count(*) FROM information_schema.tables WHERE table_schema='public' "
                "AND table_name=ANY(%s)",
                (["document_versions", "document_heads", "document_extractions",
                  "document_extraction_heads", "document_segments", "document_status_events"],),
            ).fetchone()[0] == 6
            document_tsv = conn.execute(
                "SELECT attgenerated::text, pg_get_expr(adbin, adrelid) "
                "FROM pg_attribute a JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum "
                "WHERE a.attrelid='document_segments'::regclass AND a.attname='tsv'"
            ).fetchone()
            assert document_tsv[0] == "s"
            assert "coalesce" in document_tsv[1].lower()
            assert (
                conn.execute(
                    "SELECT attgenerated::text FROM pg_attribute "
                    "WHERE attrelid='segments'::regclass AND attname='tsv'"
                ).fetchone()[0]
                == "s"
            )
            expression = conn.execute(
                "SELECT pg_get_expr(adbin, adrelid) FROM pg_attrdef "
                "WHERE adrelid='segments'::regclass AND adnum=("
                "SELECT attnum FROM pg_attribute WHERE attrelid='segments'::regclass "
                "AND attname='tsv')"
            ).fetchone()[0]
            assert "coalesce" in expression.lower()
            assert (
                conn.execute("SELECT indexdef FROM pg_indexes WHERE indexname='idx_segments_tsv'")
                .fetchone()[0]
                .lower()
                .find("using gin (tsv)")
                >= 0
            )
            source_check = conn.execute(
                "SELECT pg_get_constraintdef(oid) FROM pg_constraint"
                " WHERE conrelid='sources'::regclass AND conname='sources_kind_check'"
            ).fetchone()[0].lower()
            document_check = conn.execute(
                "SELECT pg_get_constraintdef(oid) FROM pg_constraint"
                " WHERE conrelid='documents'::regclass AND conname='documents_doc_type_check'"
            ).fetchone()[0].lower()
            assert all(name in source_check for name in ("github", "gitlab", "gitverse"))
            assert "thread" in document_check
            assert conn.execute(
                "SELECT p.slug,a.principal,a.role FROM project_access a "
                "JOIN projects p ON p.id=a.project_id ORDER BY p.slug,a.principal"
            ).fetchall() == [
                ("owned-old", "control-agent", "manager"),
                ("owned-old", "install-owner", "owner"),
            ]
            assert conn.execute(
                "SELECT count(*) FROM project_access a JOIN projects p ON p.id=a.project_id "
                "WHERE p.slug IN ('unassigned-old','transport-owner-old')"
            ).fetchone()[0] == 0
            assert conn.execute(
                "SELECT has_table_privilege('knowledge_app','project_access','INSERT'), "
                "has_table_privilege('knowledge_reader','project_access','SELECT'), "
                "has_table_privilege('knowledge_reader','project_access','INSERT')"
            ).fetchone() == (True, True, False)
            from kiber_analyst.project_access import accessible_project_slugs, has_project_access
            from kiber_analyst.project_catalog import ProjectAccessPolicy

            policy = ProjectAccessPolicy(
                version=2,
                installation_owner="install-owner",
                control_principal="control-agent",
                delegated_principals=frozenset({"control-agent"}),
                authorized_projects=frozenset(),
                legacy_project_owners={"owned-old": "install-owner"},
                legacy_project_delegations={},
                allow_project_create=True,
            )
            assert has_project_access(
                conn, principal="control-agent", project="owned-old", policy=policy,
                minimum_role="manager",
            ) is True
            assert has_project_access(
                conn, principal="control-agent", project="unassigned-old", policy=policy,
            ) is False
            assert accessible_project_slugs(
                conn, principal="control-agent", policy=policy,
            ) == ["owned-old"]

        # Exercise the actual MCP SQL path with the read-only database role:
        # current memberships are visible, while foreign and unassigned
        # projects stay hidden at list, search, document, and status boundaries.
        with psycopg.connect(dsn, autocommit=True) as conn:
            future_project = conn.execute(
                "INSERT INTO projects(slug,title) VALUES ('future-project','Future') RETURNING id"
            ).fetchone()[0]
            foreign_project = conn.execute(
                "INSERT INTO projects(slug,title) VALUES ('foreign-project','Foreign') RETURNING id"
            ).fetchone()[0]
            conn.execute(
                "INSERT INTO project_access(project_id,principal,role,grant_source) "
                "VALUES (%s,'control-agent','manager','project_creation'), "
                "(%s,'foreign-agent','owner','project_creation')",
                (future_project, foreign_project),
            )
            owned_project = conn.execute(
                "SELECT id FROM projects WHERE slug='owned-old'"
            ).fetchone()[0]
            owned_source = conn.execute(
                "INSERT INTO sources(project_id,kind,external_id,title) "
                "VALUES (%s,'document','owned-source','Owned source') RETURNING id",
                (owned_project,),
            ).fetchone()[0]
            foreign_source = conn.execute(
                "INSERT INTO sources(project_id,kind,external_id,title) "
                "VALUES (%s,'document','foreign-source','Foreign source') RETURNING id",
                (foreign_project,),
            ).fetchone()[0]
            owned_document = conn.execute(
                "INSERT INTO documents(source_id,doc_type,language) "
                "VALUES (%s,'report','ru') RETURNING id",
                (owned_source,),
            ).fetchone()[0]
            foreign_document = conn.execute(
                "INSERT INTO documents(source_id,doc_type,language) "
                "VALUES (%s,'report','ru') RETURNING id",
                (foreign_source,),
            ).fetchone()[0]
            conn.execute(
                "INSERT INTO segments(document_id,seq,text) VALUES "
                "(%s,1,'Содержимое разрешенного проекта.'), "
                "(%s,1,'Содержимое чужого проекта.')",
                (owned_document, foreign_document),
            )

        from kiber_analyst_mcp.config import MCPConfig
        from kiber_analyst_mcp.db import readonly_connection
        from kiber_analyst_mcp.tools import ToolFailure, ToolService

        reader_password = secrets.token_urlsafe(24)
        admin.execute(
            sql.SQL("ALTER ROLE knowledge_reader WITH LOGIN PASSWORD {}")
            .format(sql.Literal(reader_password))
        )
        mcp_config = MCPConfig(
            db_host="127.0.0.1",
            db_port=int(admin_info.get("port", "5433")),
            db_name="knowledge",
            db_user="knowledge_reader",
            db_password=reader_password,
            auth_token="a" * 64,
            project_policy_path=tmp_path / "no-project-policy.json",
        )
        service = ToolService(
            mcp_config,
            connection_factory=readonly_connection,
            worker_call=lambda *_args, **_kwargs: {"status": "unavailable"},
            principal_provider=lambda: "control-agent",
            policy_provider=lambda: policy,
        )
        assert {row["slug"] for row in service.list_projects()["projects"]} == {
            "owned-old", "future-project",
        }
        assert service.search("содержимое", "owned-old", source_kind="document")["results"]
        assert service.get_document(str(owned_document))["document"]["id"] == str(owned_document)
        with pytest.raises(ToolFailure, match="Project was not found"):
            service.search("содержимое", "foreign-project")
        with pytest.raises(ToolFailure, match="Document was not found"):
            service.get_document(str(foreign_document))
        with pytest.raises(ToolFailure, match="Project was not found"):
            service.ingest_status("unassigned-old")

        assert run_migrations(dsn)["status"] == "current"

        held_lock = psycopg.connect(dsn, autocommit=True)
        assert held_lock.execute("SELECT pg_try_advisory_lock(%s, %s)", LOCK_KEY).fetchone()[0]
        try:
            with pytest.raises(MigrationError, match="MIGRATION_LOCK_BUSY"):
                run_migrations(dsn, dry_run=True)
        finally:
            held_lock.execute("SELECT pg_advisory_unlock(%s, %s)", LOCK_KEY)
            held_lock.close()

        # A temporary forward migration fails after DDL but before registration;
        # its own transaction must remove both the DDL and any ledger update.
        rollback_catalog = tmp_path / "rollback-migrations"
        shutil.copytree(MIGRATIONS, rollback_catalog)
        next_number = max(
            int(path.name[:4])
            for path in rollback_catalog.glob("[0-9][0-9][0-9][0-9]_*.sql")
        ) + 1
        rollback_version = f"{next_number:04d}_rollback_probe"
        rollback_file = f"{rollback_version}.sql"
        rollback_sql = (
            "CREATE TABLE migration_rollback_probe (id integer);\n"
            "SELECT 1 / 0;\n"
            f"INSERT INTO schema_migrations(version) VALUES ('{rollback_version}');\n"
        )
        (rollback_catalog / rollback_file).write_text(rollback_sql, encoding="utf-8")
        manifest_path = rollback_catalog / "checksums.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["migrations"].append(
            {
                "version": rollback_version,
                "file": rollback_file,
                "sha256": hashlib.sha256(rollback_sql.encode()).hexdigest(),
            }
        )
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        with pytest.raises(MigrationError, match="MIGRATION_FAILED") as error:
            run_migrations(dsn, target=rollback_version, migrations_dir=rollback_catalog)
        assert error.value.sqlstate == "22012"
        with psycopg.connect(dsn) as conn:
            assert (
                conn.execute("SELECT to_regclass('public.migration_rollback_probe')").fetchone()[0]
                is None
            )
            assert (
                conn.execute(
                    "SELECT count(*) FROM schema_migrations WHERE version=%s",
                    (rollback_version,),
                ).fetchone()[0]
                == 0
            )
    finally:
        if created_database:
            admin.execute("DROP DATABASE IF EXISTS knowledge WITH (FORCE)")
        if created_roles:
            for role in ("knowledge_reader", "knowledge_app", "knowledge_owner"):
                admin.execute(f'DROP ROLE IF EXISTS "{role}"')
        admin.close()
