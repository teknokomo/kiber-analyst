from __future__ import annotations

from pathlib import Path


def test_external_discussions_migration_records_its_version_idempotently() -> None:
    migration = Path(__file__).parents[1] / "migrations" / "0006_external_discussions.sql"
    sql = migration.read_text(encoding="utf-8")
    assert "ALTER TABLE documents" in sql
    assert "ADD COLUMN IF NOT EXISTS external_ref text" in sql
    assert "uq_documents_source_external_ref" in sql
    assert "ADD COLUMN IF NOT EXISTS thread_ref text" in sql
    assert "ADD COLUMN IF NOT EXISTS parent_external_ref text" in sql
    assert "ADD COLUMN IF NOT EXISTS item_kind text" in sql
    assert (
        "INSERT INTO schema_migrations(version) VALUES ('0006_external_discussions')"
        in sql
    )
    assert "ON CONFLICT DO NOTHING;" in sql


def test_external_discussions_migration_does_not_touch_telegram_or_asr() -> None:
    migration = Path(__file__).parents[1] / "migrations" / "0006_external_discussions.sql"
    sql = migration.read_text(encoding="utf-8")
    assert "telegram_service_events" not in sql
    assert "asr_runs" not in sql
    assert "asr_segments" not in sql


def test_external_item_uniqueness_is_scoped_per_source() -> None:
    migration = Path(__file__).parents[1] / "migrations" / "0006_external_discussions.sql"
    sql = migration.read_text(encoding="utf-8")
    # The same repository may live in two projects: external refs are unique
    # per document, while Telegram rows keep their global uniqueness.
    assert "DROP INDEX IF EXISTS uq_segments_external_ref;" in sql
    assert "uq_segments_external_ref_telegram" in sql
    assert "AND item_kind IS NULL" in sql
    assert "uq_segments_document_external_ref" in sql


def test_external_discussions_migration_grants_are_read_write_scoped() -> None:
    migration = Path(__file__).parents[1] / "migrations" / "0006_external_discussions.sql"
    sql = migration.read_text(encoding="utf-8")
    assert "GRANT SELECT, INSERT, UPDATE ON documents, segments TO knowledge_app;" in sql
    assert "GRANT SELECT, INSERT, UPDATE ON snapshots TO knowledge_app;" in sql
    assert "GRANT SELECT ON documents, segments TO knowledge_reader;" in sql


def test_external_check_migration_adds_only_supported_provider_and_thread_values() -> None:
    migration = (
        Path(__file__).parents[1]
        / "migrations"
        / "0008_external_check_constraints.sql"
    )
    sql = migration.read_text(encoding="utf-8").lower()
    assert "drop constraint if exists sources_kind_check" in sql
    assert "drop constraint if exists documents_doc_type_check" in sql
    for provider in ("github", "gitlab", "gitverse"):
        assert f"'{provider}'::text" in sql
    assert "'thread'::text" in sql
    assert "'external'::text" not in sql
    assert "external_ingest" not in sql
    assert "runs_status_check" not in sql
    assert (
        "insert into schema_migrations(version) values ('0008_external_check_constraints')"
        in sql
    )
    assert "on conflict do nothing;" in sql


def test_project_access_migration_only_seeds_explicit_creator_metadata() -> None:
    migration = Path(__file__).parents[1] / "migrations" / "0009_project_access.sql"
    sql = migration.read_text(encoding="utf-8").lower()
    assert "create table project_access" in sql
    assert "role in ('reader', 'manager', 'owner')" in sql
    assert "kiber_control_owner" in sql
    assert "kiber_control_creator" in sql
    assert "project_name" not in sql
    assert "source contents" in sql
    assert "insert into schema_migrations(version) values ('0009_project_access')" in sql
    assert "on conflict do nothing;" in sql


def test_document_revision_migration_is_source_scoped_and_immutable() -> None:
    migration = Path(__file__).parents[1] / "migrations" / "0010_document_revisions.sql"
    sql = migration.read_text(encoding="utf-8").lower()
    assert "uq_managed_document_source" in sql
    assert "on documents (source_id)" in sql
    assert "document_versions" in sql
    assert "unique (document_id, original_sha256)" in sql
    assert "document_extraction_heads" in sql
    assert "document_segments" in sql
    assert "to_tsvector('russian'::regconfig, coalesce(text, ''))" in sql
    assert "snapshots" not in sql
    assert "segments.external_ref" not in sql
    assert "insert into schema_migrations(version) values ('0010_document_revisions')" in sql


def test_markdown_parser_identity_is_added_by_a_forward_migration() -> None:
    migration = Path(__file__).parents[1] / "migrations" / "0011_markdown_extractions.sql"
    sql = " ".join(migration.read_text(encoding="utf-8").lower().split())
    assert "drop constraint document_extractions_parser_name_check" in sql
    assert "'utf8-markdown'" in sql
    assert "check (parser_name in ('utf8-text', 'utf8-markdown', 'pypdf', 'python-docx')) not valid" in sql
    assert "validate constraint document_extractions_parser_name_check" in sql
    assert "insert into schema_migrations(version) values ('0011_markdown_extractions')" in sql


def test_base_schema_fixture_includes_external_columns() -> None:
    fixture = Path(__file__).parents[1] / "tests" / "fixtures" / "knowledge_base_test_schema.sql"
    sql = fixture.read_text(encoding="utf-8")
    assert "external_ref text" in sql
    assert "thread_ref text" in sql
    assert "parent_external_ref text" in sql
    assert "item_kind text" in sql
    assert "uq_documents_source_external_ref" in sql
    assert "'0006_external_discussions'" in sql


def test_tsv_migration_makes_it_generated_with_explicit_config() -> None:
    migration = (
        Path(__file__).parents[1] / "migrations" / "0007_segments_tsv_generated.sql"
    )
    sql = migration.read_text(encoding="utf-8")
    assert "GENERATED ALWAYS AS (" in sql
    assert "to_tsvector('russian'::regconfig, coalesce(text, ''))" in sql
    assert ") STORED;" in sql
    # The one-argument to_tsvector depends on default_text_search_config and is
    # not immutable, so it must not appear anywhere in the migration.
    assert "to_tsvector(text" not in sql
    assert "INSERT INTO schema_migrations(version)"
    assert "VALUES ('0007_segments_tsv_generated')" in sql
    assert "ON CONFLICT DO NOTHING;" in sql


def test_tsv_migration_checks_the_existing_mechanism_first() -> None:
    migration = (
        Path(__file__).parents[1] / "migrations" / "0007_segments_tsv_generated.sql"
    )
    sql = migration.read_text(encoding="utf-8")
    assert "pg_attribute" in sql and "attgenerated" in sql
    assert "pg_trigger" in sql
    # A foreign trigger must abort the migration (version stays unrecorded)
    # instead of being silently bypassed.
    assert "RAISE EXCEPTION 'segments has % custom trigger(s)" in sql
    # Plain columns (attgenerated IS NULL or '') must be converted, and any
    # other generation kind must abort with an exception.
    assert "IF generated_kind IS NOT NULL AND generated_kind <> ''" in sql
    assert "RAISE EXCEPTION 'segments.tsv generation kind % is not supported'" in sql


def test_base_schema_fixture_declares_generated_tsv() -> None:
    fixture = Path(__file__).parents[1] / "tests" / "fixtures" / "knowledge_base_test_schema.sql"
    normalized = " ".join(fixture.read_text(encoding="utf-8").split()).lower()
    assert (
        "tsv tsvector generated always as ( "
        "to_tsvector('russian'::regconfig, coalesce(text, '')) ) stored,"
        in normalized
    )


def test_external_loader_does_not_fill_tsv_manually() -> None:
    loader = (
        Path(__file__).parents[1] / "src" / "kiber_analyst" / "external_load.py"
    )
    assert "tsv" not in loader.read_text(encoding="utf-8")
