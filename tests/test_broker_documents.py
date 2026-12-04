from __future__ import annotations

import hashlib
import uuid
from io import BytesIO
from pathlib import Path

import pytest

from kiber_analyst import broker
from kiber_analyst.document_extract import (
    MAX_MARKDOWN_SECTION_DEPTH,
    MAX_MARKDOWN_SECTION_TITLE_CHARS,
    _markdown_blocks,
)

MARKDOWN_LOCATOR = {
    "kind": "markdown_paragraph", "block": 3,
    "byte_start": 31, "byte_end": 198,
    "start": 0, "end": 101,
    "line_start": 3, "line_end": 3,
    "section_path": ["Проверка Омисы"],
}
MARKDOWN_TABLE_LOCATOR = {**MARKDOWN_LOCATOR, "kind": "markdown_table", "row": 1}
MARKDOWN_CODE_LOCATOR = {
    **MARKDOWN_LOCATOR, "kind": "markdown_code", "fence": "`", "language": "python",
}


@pytest.fixture
def document_broker(tmp_path: Path):
    (tmp_path / "broker").mkdir(mode=0o700)
    upload_id = str(uuid.uuid4())
    upload = {
        "version": 1,
        "upload_id": upload_id,
        "project": "project-a",
        "source_id": "document:guide",
        "title": "Synthetic guide",
        "extension": "txt",
        "size_bytes": 9,
        "sha256": hashlib.sha256(b"test text").hexdigest(),
        "created_at": 1_800_000_000,
        "staged": True,
    }
    jobs: dict[str, dict] = {}
    submitted: list[tuple[list[str], str]] = []
    overview = {
        "source_id": "document:guide", "project": "project-a",
        "document_id": "00000000-0000-0000-0000-000000000902",
        "current_version": 1,
        "versions": [{
            "version": 1,
            "version_id": "00000000-0000-0000-0000-000000000903",
            "extraction_id": "00000000-0000-0000-0000-000000000904",
            "extraction_version": 1,
            "extractions": [{
                "extraction_id": "00000000-0000-0000-0000-000000000904",
                "extraction_version": 1,
            }],
            "extraction_status": "complete", "segments": 1,
            "document_status": "undetermined", "nonempty": 1,
            "embeddings": 0, "nonempty_without_embeddings": 1,
        }],
    }

    def api(action: str, **kwargs):
        if action == "project-catalog":
            return {"projects": [{"slug": "project-a"}, {"slug": "project-b"}]}
        if action == "document-upload-overview":
            if kwargs.get("upload_id") != upload_id:
                raise broker.JobsError("DOCUMENT_UPLOAD_NOT_FOUND")
            return dict(upload)
        if action == "document-source-overview":
            if (kwargs.get("source_id") != "document:guide"
                    or kwargs.get("project") != "project-a"):
                raise broker.JobsError("DOCUMENT_SOURCE_NOT_FOUND")
            return dict(overview)
        if action == "status":
            return jobs[kwargs["job_id"]]
        if action == "result":
            return jobs[kwargs["job_id"]]
        raise AssertionError(action)

    def submit(argv: list[str], *, idempotency_key: str):
        job_id = str(uuid.uuid5(uuid.NAMESPACE_OID, idempotency_key))
        jobs.setdefault(job_id, {"state": "queued", "progress": {}})
        submitted.append((argv, idempotency_key))
        return {"job_id": job_id}

    app = broker.Broker(
        tmp_path, {}, api, submit, authorized_projects={"project-a"},
    )
    try:
        yield app, upload, jobs, submitted
    finally:
        app.db.close()


def test_document_upload_authorization_is_project_scoped(document_broker):
    app, _upload, _jobs, _submitted = document_broker
    assert app.handle(
        "client", "document-upload-authorize", "project-a", "document:guide",
    )["authorized"] is True
    with pytest.raises(broker.Refused, match="PROJECT_NOT_ALLOWED"):
        app.handle(
            "client", "document-upload-authorize", "project-b", "document:guide",
        )
    with pytest.raises(broker.Refused, match="INVALID_SOURCE_ID"):
        app.handle("client", "document-upload-authorize", "project-a", "github:org/repo")


def test_document_import_dry_run_and_real_import_are_bound_and_idempotent(document_broker):
    app, upload, jobs, submitted = document_broker
    dry_run = app.handle("client", "document-import-dry-run", upload["upload_id"])
    dry_repeat = app.handle("client", "document-import-dry-run", upload["upload_id"])
    assert dry_run["request_id"] == dry_repeat["request_id"]
    assert dry_run["job_id"] == dry_repeat["job_id"]
    assert len(submitted) == 1
    assert submitted[0][0] == [
        "document", "import", "--upload-id", upload["upload_id"],
        "--project", "project-a", "--source-id", "document:guide", "--dry-run",
    ]

    real = app.handle("client", "document-import", upload["upload_id"])
    replay = app.handle("client", "document-import", upload["upload_id"])
    assert real["request_id"] == replay["request_id"]
    assert real["job_id"] == replay["job_id"]
    assert real["request_id"] != dry_run["request_id"]
    assert len(submitted) == 2
    assert submitted[1][0][-2:] == ["--project", "project-a"] or submitted[1][0][-2:] == [
        "--source-id", "document:guide",
    ]
    assert any(item["source_id"] == "document:guide" for item in app.source_list("client")["sources"])
    jobs[real["job_id"]] = {"state": "done", "progress": {}}


@pytest.mark.parametrize("failure_code", ["STORAGE_WRITE_FAILED", "STORAGE_UNAVAILABLE"])
def test_failed_document_dry_run_can_start_a_new_storage_attempt(document_broker, failure_code):
    app, upload, jobs, submitted = document_broker
    first = app.handle("client", "document-import-dry-run", upload["upload_id"])
    old_job_id = first["job_id"]
    jobs[old_job_id] = {
        "state": "failed",
        "progress": {},
        "status": "failed",
        "error": {
            "category": "document_import_error",
            "code": failure_code,
            "diagnostic": {"stage": "target_directory", "errno": "EACCES"},
        },
    }

    # Repeating the public dry-run command after a terminal storage failure
    # starts a bounded retry attempt using the same staged upload and argv.
    second = app.handle("client", "document-import-dry-run", upload["upload_id"])

    assert second["request_id"] == first["request_id"]
    assert second["job_id"] != old_job_id
    assert second["attempt"] == 2
    assert second["status"] == "queued"
    assert second.get("error_code") is None
    assert len(submitted) == 2
    assert submitted[1][0] == submitted[0][0]
    assert submitted[1][1] == f"broker:{first['request_id']}:2"

    replay = app.handle("client", "document-import-dry-run", upload["upload_id"])
    assert replay["request_id"] == second["request_id"]
    assert replay["job_id"] == second["job_id"]
    assert replay["attempt"] == second["attempt"]
    assert replay["status"] == "queued"
    assert len(submitted) == 2


def test_document_import_rechecks_rights_and_manifest_on_retry(document_broker):
    app, upload, jobs, submitted = document_broker
    request = app.handle("client", "document-import", upload["upload_id"])
    jobs[request["job_id"]] = {
        "state": "failed",
        "progress": {},
        "error": {"category": "network_error", "code": "STORAGE_UNAVAILABLE"},
    }
    # Transient transport failures remain retryable while stable document
    # failure codes remain specific and non-retryable.
    assert app.status(app.row("client", request["request_id"]))["error_code"] == "network_error"
    app.authorized_projects.clear()
    with pytest.raises(broker.Refused, match="PROJECT_NOT_ALLOWED"):
        app.handle("client", "retry", request["request_id"])
    assert len(submitted) == 1


def test_document_import_rejects_mutated_staged_revision(document_broker):
    app, upload, jobs, submitted = document_broker
    request = app.handle("client", "document-import", upload["upload_id"])
    jobs[request["job_id"]] = {
        "state": "failed",
        "progress": {},
        "error": {"category": "network_error", "code": "STORAGE_UNAVAILABLE"},
    }
    upload["sha256"] = "0" * 64
    with pytest.raises(broker.Refused, match="SOURCE_REVISION_CHANGED"):
        app.handle("client", "retry", request["request_id"])
    assert len(submitted) == 1


def test_document_upload_cannot_claim_a_static_source(document_broker, tmp_path: Path):
    app, _upload, _jobs, _submitted = document_broker
    app.sources["document:guide"] = {"project": "project-a"}
    with pytest.raises(broker.Refused, match="DOCUMENT_SOURCE_ID_RESERVED"):
        app.handle("client", "document-upload-authorize", "project-a", "document:guide")


def test_document_source_status_reports_pending_import_without_leaking_paths(document_broker):
    app, upload, jobs, _submitted = document_broker
    request = app.handle("client", "document-import", upload["upload_id"])
    jobs[request["job_id"]] = {"state": "running", "progress": {"completed": 0, "total": 1}}
    original_api = app.worker_api

    def api(action: str, **kwargs):
        if action == "document-source-overview":
            raise broker.JobsError("document row has not been committed yet")
        return original_api(action, **kwargs)

    app.worker_api = api
    status = app.handle("client", "source-status", "document:guide", "project-a")
    assert status["status"] == "import_pending"
    assert status["source_id"] == "document:guide"
    assert status["project"] == "project-a"
    assert status["requests"][0]["request_id"] == request["request_id"]
    assert status["requests"][0]["status"] == "running"
    assert "path" not in repr(status) and "storage_key" not in repr(status)


def test_document_import_partial_result_is_visible_through_restricted_status(document_broker):
    app, upload, jobs, _submitted = document_broker
    request = app.handle("client", "document-import", upload["upload_id"])
    jobs[request["job_id"]] = {
        "state": "failed",
        "progress": {"completed": 1, "total": 1},
        "status": "partial",
        "extraction_status": "partial",
        "dry_run": True,
        "rollback_confirmed": True,
        "error": {"category": "document_extraction_partial", "code": "DOCUMENT_EXTRACTION_PARTIAL"},
        "incomplete": [
            {"reason": "no_text_layer", "page": 4},
            {"reason": "unsafe/path", "page": 5},
            {"reason": "invalid_reason", "page": 5},
            {"reason": "../../unsafe", "page": 0},
        ],
        "incomplete_count": 3,
    }

    report = app.safe_job_status("client", request["request_id"])

    assert report["status"] == "partial"
    assert report["worker_state"] == "failed"
    assert report["error_code"] == "DOCUMENT_EXTRACTION_PARTIAL"
    assert report["extraction_status"] == "partial"
    assert report["dry_run"] is True
    assert report["rollback_confirmed"] is True
    assert report["incomplete"] == [
        {"reason": "no_text_layer", "page": 4},
        {"reason": "invalid_reason", "page": 5},
    ]
    assert report["incomplete_count"] == 3
    assert "/" not in repr(report)


def test_document_storage_diagnostic_is_allowlisted_in_restricted_status(document_broker):
    app, upload, jobs, _submitted = document_broker
    request = app.handle("client", "document-import-dry-run", upload["upload_id"])
    jobs[request["job_id"]] = {
        "state": "failed",
        "progress": {},
        "status": "failed",
        "error": {
            "category": "document_import_error",
            "code": "STORAGE_WRITE_FAILED",
            "diagnostic": {
                "stage": "temporary_fsync",
                "errno": "ENOSPC",
                "path": "/private/document.md",
                "message": "private title and bytes",
            },
        },
    }

    report = app.safe_job_status("client", request["request_id"])

    assert report["error_code"] == "STORAGE_WRITE_FAILED"
    assert report["error_diagnostic"] == {
        "stage": "temporary_fsync",
        "errno": "ENOSPC",
    }
    assert "/private" not in repr(report)
    assert "private title" not in repr(report)

    jobs[request["job_id"]]["error"]["diagnostic"]["stage"] = "unsafe/path"
    unsafe = app.safe_job_status("client", request["request_id"])
    assert "error_diagnostic" not in unsafe


def test_document_source_search_passes_filters_and_safe_provenance(document_broker):
    app, _upload, _jobs, submitted = document_broker
    app.handle("client", "source-add", "document:guide", "project-a")
    document_id = "00000000-0000-0000-0000-000000000902"
    result_item = {
        "source_id": "document:guide", "source_kind": "document",
        "project_slug": "project-a", "document_id": document_id,
        "document_version_id": "00000000-0000-0000-0000-000000000903",
        "document_extraction_id": "00000000-0000-0000-0000-000000000904",
        "document_version": 2, "document_extraction_version": 3,
        "document_status": "proposal",
        "locator": dict(MARKDOWN_LOCATOR),
        "posted_at": None, "score": 0.5, "text": "Synthetic passage",
        "file_path": "/private/document.txt",
    }

    def api(action: str, **kwargs):
        if action == "document-source-overview":
            return {
                "document_id": document_id,
                "versions": [{"version": 1}],
            }
        if action == "status":
            return {"state": "done"}
        if action == "result":
            return {"mode": "fts", "degraded": True, "results": [result_item]}
        raise AssertionError(action)

    app.worker_api = api
    response = app.handle(
        "client", "search-source", "document:guide", "project-a", "alignment",
        "--document-version", "2", "--document-status", "proposal",
        "--document-extraction-version", "3",
    )

    argv = submitted[-1][0]
    assert argv[:10] == [
        "search", "alignment", "--project", "project-a", "--limit", "5",
        "--source-kind", "document", "--source-id", "document:guide",
    ]
    assert argv[10:-1] == [
        "--document-version", "2", "--document-status", "proposal",
        "--document-extraction-version", "3",
    ]
    assert argv[-1] == "--json"
    assert response["project"] == "project-a"
    assert response["source_id"] == "document:guide"
    assert response["results"][0]["document_version"] == 2
    assert response["results"][0]["document_extraction_version"] == 3
    assert response["results"][0]["locator"] == result_item["locator"]
    assert "file_path" not in repr(response)


def test_document_source_search_rejects_other_document_id_before_dispatch(document_broker):
    app, _upload, _jobs, submitted = document_broker
    app.handle("client", "source-add", "document:guide", "project-a")
    app.worker_api = lambda action, **_kwargs: {
        "document_id": "00000000-0000-0000-0000-000000000902",
        "versions": [{"version": 1}],
    }
    with pytest.raises(broker.Refused, match="DOCUMENT_SCOPE_MISMATCH"):
        app.handle(
            "client", "search-source", "document:guide", "project-a", "query",
            "--document-id", "00000000-0000-0000-0000-000000000999",
        )
    assert submitted == []


@pytest.mark.parametrize("changes", [
    {"file_path": "/private/document.md"},
    {"section_path": "Проверка Омисы"},
    {"byte_end": 4_000_000_001},
    {"fence": []},
    {"end": -1},
])
def test_document_search_rejects_unsafe_markdown_locator_fields(document_broker, changes):
    app, _upload, _jobs, _submitted = document_broker
    app.handle("client", "source-add", "document:guide", "project-a")
    document_id = "00000000-0000-0000-0000-000000000902"
    locator = dict(MARKDOWN_LOCATOR)
    locator.update(changes)

    def api(action: str, **_kwargs):
        if action == "document-source-overview":
            return {"document_id": document_id, "versions": [{"version": 1}]}
        if action == "status":
            return {"state": "done"}
        if action == "result":
            return {"mode": "fts", "degraded": True, "results": [{
                "source_id": "document:guide", "document_id": document_id,
                "document_version_id": "00000000-0000-0000-0000-000000000903",
                "document_extraction_id": "00000000-0000-0000-0000-000000000904",
                "document_version": 1, "document_extraction_version": 1,
                "document_status": "undetermined", "locator": locator,
                "text": "Synthetic passage", "score": 0.5,
            }]}
        raise AssertionError(action)

    app.worker_api = api
    with pytest.raises(broker.Refused, match="SEARCH_RESULT_INVALID"):
        app.handle("client", "search-source", "document:guide", "project-a", "query")


def test_markdown_locator_accepts_supported_byte_offset_boundary():
    locator = {**MARKDOWN_LOCATOR, "byte_end": 4_000_000_000}
    assert broker._safe_document_locator(locator) == locator


@pytest.mark.parametrize("section_path", [
    ["A" * (MAX_MARKDOWN_SECTION_TITLE_CHARS + 1)],
    ["heading"] * (MAX_MARKDOWN_SECTION_DEPTH + 1),
])
def test_markdown_locator_rejects_section_path_beyond_parser_contract(section_path):
    locator = {**MARKDOWN_LOCATOR, "section_path": section_path}
    with pytest.raises(broker.Refused, match="SEARCH_RESULT_INVALID"):
        broker._safe_document_locator(locator)


def _search_source_with_locator(document_broker, locator, text):
    app, _upload, _jobs, _submitted = document_broker
    app.handle("client", "source-add", "document:guide", "project-a")
    document_id = "00000000-0000-0000-0000-000000000902"
    result_item = {
        "source_id": "document:guide",
        "document_id": document_id,
        "document_version_id": "00000000-0000-0000-0000-000000000903",
        "document_extraction_id": "00000000-0000-0000-0000-000000000904",
        "document_version": 1,
        "document_extraction_version": 1,
        "document_status": "undetermined",
        "locator": locator,
        "text": text,
        "score": 0.5,
    }

    def api(action: str, **_kwargs):
        if action == "document-source-overview":
            return {"document_id": document_id, "versions": [{"version": 1}]}
        if action == "status":
            return {"state": "done"}
        if action == "result":
            return {"mode": "fts", "degraded": True, "results": [result_item]}
        raise AssertionError(action)

    app.worker_api = api
    return app.handle("client", "search-source", "document:guide", "project-a", "fragment")


@pytest.mark.parametrize("language", ["{python}", "{.python}", "text/x-python"])
def test_markdown_parser_code_locators_pass_through_broker_search(document_broker, language):
    markdown = (
        "# Проверка Омисы\n\nРусский текст в Markdown.\n\n"
        f"```{language}\nprint('синтетическая проверка')\n```\n"
    )
    blocks = list(_markdown_blocks(BytesIO(markdown.encode("utf-8"))))
    code_block = next(block for block in blocks if block.locator["kind"] == "markdown_code"
                      and "language" in block.locator)
    assert code_block.locator["language"] == language
    assert code_block.locator["section_path"] == ["Проверка Омисы"]

    response = _search_source_with_locator(document_broker, code_block.locator, code_block.text)

    assert response["results"][0]["locator"] == code_block.locator


def test_markdown_parser_omits_unsupported_code_label_from_locator(document_broker):
    markdown = "# Тест\n\n```../../etc/passwd\nсинтетический текст\n```\n"
    blocks = list(_markdown_blocks(BytesIO(markdown.encode("utf-8"))))
    opening_fence = next(
        block for block in blocks
        if block.locator["kind"] == "markdown_code" and block.text.startswith("```")
    )
    assert "language" not in opening_fence.locator

    response = _search_source_with_locator(document_broker, opening_fence.locator, opening_fence.text)

    assert response["results"][0]["locator"] == opening_fence.locator


def test_long_multiline_setext_locator_passes_through_broker_search(document_broker):
    first = "A" * 35_000
    second = "B" * 35_000
    markdown = f"{first}\n{second}\n=====\n\nТекст после длинного раздела.\n"
    blocks = list(_markdown_blocks(BytesIO(markdown.encode("utf-8"))))
    passage = next(block for block in blocks if block.text.strip() == "Текст после длинного раздела.")
    assert len(passage.locator["section_path"][0]) > 65_536
    assert len(passage.locator["section_path"][0]) <= MAX_MARKDOWN_SECTION_TITLE_CHARS

    response = _search_source_with_locator(document_broker, passage.locator, passage.text)

    assert response["results"][0]["locator"] == passage.locator


def test_markdown_final_line_without_newline_keeps_section_path(document_broker):
    markdown = "# Раздел Омисы\nТекст без завершающего перевода строки"
    blocks = list(_markdown_blocks(BytesIO(markdown.encode("utf-8"))))
    passage = next(block for block in blocks if block.text.startswith("Текст без"))
    assert passage.locator["section_path"] == ["Раздел Омисы"]

    response = _search_source_with_locator(document_broker, passage.locator, passage.text)

    assert response["results"][0]["locator"] == passage.locator


def test_document_search_retry_preserves_filters_and_rechecks_registration(document_broker):
    app, _upload, _jobs, submitted = document_broker
    app.handle("client", "source-add", "document:guide", "project-a")

    def api(action: str, **kwargs):
        if action == "document-source-overview":
            return {
                "document_id": "00000000-0000-0000-0000-000000000902",
                "versions": [{"version": 1}],
            }
        if action == "status":
            return {"state": "failed"}
        if action == "result":
            return {"error": {"category": "network_error"}}
        raise AssertionError(action)

    app.worker_api = api
    first = app.handle(
        "client", "search-source", "document:guide", "project-a", "alignment",
        "--document-version", "1", "--document-status", "proposal",
    )
    assert first["status"] == "failed"
    saved_argv = list(submitted[-1][0])
    app.status = lambda _row: {
        "status": "failed", "retryable": True, "attempt": 1,
    }

    retried = app.handle("client", "retry", first["request_id"])
    assert retried["attempt"] == 2
    assert submitted[-1][0] == saved_argv

    app.authorized_projects.clear()
    with pytest.raises(broker.Refused, match="PROJECT_NOT_ALLOWED"):
        app.handle("client", "retry", first["request_id"])
    assert len(submitted) == 2


def test_project_search_retries_keep_document_filters(document_broker):
    app, _upload, _jobs, submitted = document_broker
    app.worker_api = lambda action, **_kwargs: (
        {"state": "failed"} if action == "status" else
        {"error": {"category": "network_error"}} if action == "result" else
        (_ for _ in ()).throw(AssertionError(action))
    )
    first = app.handle(
        "client", "search-project", "project-a", "alignment",
        "--document-status", "proposal",
    )
    assert first["status"] == "failed"
    saved_argv = list(submitted[-1][0])
    assert "--source-kind" in saved_argv and "document" in saved_argv
    app.status = lambda _row: {
        "status": "failed", "retryable": True, "attempt": 1,
    }

    retried = app.handle("client", "retry", first["request_id"])
    assert retried["attempt"] == 2
    assert submitted[-1][0] == saved_argv


def test_project_search_passes_document_filters_and_returns_locator(document_broker):
    app, _upload, _jobs, submitted = document_broker
    result_item = {
        "source_id": "document:guide",
        "document_id": "00000000-0000-0000-0000-000000000902",
        "document_version_id": "00000000-0000-0000-0000-000000000903",
        "document_extraction_id": "00000000-0000-0000-0000-000000000904",
        "document_version": 2, "document_extraction_version": 1,
        "document_status": "approved",
        "locator": dict(MARKDOWN_TABLE_LOCATOR),
        "text": "A project passage", "score": 0.6,
    }
    app.worker_api = lambda action, **_kwargs: (
        {"state": "done"} if action == "status" else
        {"mode": "fts", "degraded": True, "results": [result_item]}
        if action == "result" else
        (_ for _ in ()).throw(AssertionError(action))
    )

    response = app.handle(
        "client", "search-project", "project-a", "passage",
        "--document-version", "2", "--document-status", "approved",
    )

    argv = submitted[0][0]
    assert argv[6:8] == ["--source-kind", "document"]
    assert argv[8:-1] == [
        "--document-version", "2", "--document-status", "approved",
    ]
    assert response["project"] == "project-a"
    assert response["results"][0]["document_version_id"] == result_item["document_version_id"]
    assert response["results"][0]["locator"] == result_item["locator"]


def test_delayed_document_search_result_rechecks_project_and_source_access(
    document_broker, monkeypatch,
):
    app, _upload, _jobs, _submitted = document_broker
    app.handle("client", "source-add", "document:guide", "project-a")
    document_id = "00000000-0000-0000-0000-000000000902"
    result_item = {
        "source_id": "document:guide", "document_id": document_id,
        "document_version_id": "00000000-0000-0000-0000-000000000903",
        "document_extraction_id": "00000000-0000-0000-0000-000000000904",
        "document_version": 1, "document_extraction_version": 1,
        "document_status": "undetermined",
        "locator": dict(MARKDOWN_CODE_LOCATOR),
        "text": "Current passage", "score": 0.5,
    }
    states = {}

    def api(action: str, **kwargs):
        if action == "document-source-overview":
            return {"document_id": document_id, "versions": [{"version": 1}]}
        if action == "status":
            return {"state": states.get(kwargs["job_id"], "running")}
        if action == "result":
            return {"mode": "fts", "degraded": True, "results": [result_item]}
        raise AssertionError(action)

    app.worker_api = api
    monkeypatch.setattr(broker, "SEARCH_WAIT_SECONDS", 0)
    pending = app.handle(
        "client", "search-source", "document:guide", "project-a", "passage",
    )
    assert pending["error_code"] == "SEARCH_PENDING"
    states[pending["job_id"]] = "done"

    result = app.handle("client", "search-result", pending["request_id"])
    assert result["project"] == "project-a"
    assert result["source_id"] == "document:guide"
    assert result["results"][0]["locator"] == result_item["locator"]

    app.authorized_projects.clear()
    with pytest.raises(broker.Refused, match="PROJECT_NOT_ALLOWED"):
        app.handle("client", "search-result", pending["request_id"])
