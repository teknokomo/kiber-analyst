"""Version-scoped embeddings for extracted document segments."""

from __future__ import annotations

import json
import random
import re
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

from kiber_analyst.config_paths import config_path
from kiber_analyst.embed import (
    BATCH_SIZE,
    _connect,
    _embed_resilient,
    _required_env,
    _safe_db_message,
)
from kiber_analyst.embedding_api import (
    MODEL_KEY,
    ProviderError,
    create_client,
    load_provider_settings,
)
from kiber_analyst.errors import EmbedError
from kiber_analyst.paths import write_json_atomic
from kiber_analyst.project_access import has_project_access, valid_principal
from kiber_analyst.project_catalog import read_project_access_policy

SOURCE_RE = re.compile(r"document:([a-z0-9][a-z0-9._-]{0,62})\Z")
MAX_DOCUMENT_SEGMENTS = 500_000


def _decode_checkpoint(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            decoded = json.loads(value)
            return decoded if isinstance(decoded, dict) else {}
        except json.JSONDecodeError:
            return {}
    return {}


def _report(path: Path | None, value: dict[str, Any]) -> None:
    if path is None:
        return
    try:
        write_json_atomic(path, value)
    except OSError:
        # A report is auxiliary; committed vectors remain authoritative.
        return


def document_source_overview(
    source_id: str,
    *,
    project: str,
    principal: str,
    env_path: Path = config_path("knowledge.conf"),
    policy_path: Path = config_path("project-access.json"),
) -> dict[str, Any]:
    """Return bounded, secret-free document version and embedding counters."""
    match = SOURCE_RE.fullmatch(source_id) if isinstance(source_id, str) else None
    if match is None or not isinstance(project, str) or not re.fullmatch(
        r"[a-z0-9][a-z0-9-]{0,62}", project
    ):
        raise EmbedError("Document source scope is invalid")
    if not valid_principal(principal):
        raise EmbedError("Document project access was denied")
    try:
        config = _required_env(env_path)
        policy = read_project_access_policy(policy_path)
        conn = _connect(config)
    except Exception as exc:
        raise EmbedError(f"Document database is unavailable ({type(exc).__name__})") from exc
    try:
        with conn.transaction(), conn.cursor() as cursor:
            if not has_project_access(
                conn, principal=principal, project=project,
                minimum_role="manager", policy=policy,
            ):
                raise EmbedError("Document project access was denied")
            cursor.execute(
                """SELECT d.id, s.title, v.version_number, v.id, x.id,
                          x.extraction_number,
                          x.status, x.segment_count, status.status,
                          dh.version_id=v.id, h.extraction_id=x.id,
                          count(ds.id) FILTER (WHERE btrim(ds.text)<>'') AS nonempty,
                          count(e.owner_id) FILTER (WHERE btrim(ds.text)<>''
                            AND e.content_hash=ds.content_hash) AS embeddings,
                          v.original_sha256, v.original_size_bytes
                   FROM projects p
                   JOIN sources s ON s.project_id=p.id AND s.kind='document'
                     AND s.external_id=%s
                   JOIN documents d ON d.source_id=s.id
                     AND d.doc_type='report' AND d.meta->>'kiber_document'='true'
                   LEFT JOIN document_versions v ON v.document_id=d.id
                   LEFT JOIN document_heads dh ON dh.document_id=d.id
                   LEFT JOIN document_extraction_heads h ON h.version_id=v.id
                   LEFT JOIN document_extractions x ON x.version_id=v.id
                   LEFT JOIN document_segments ds ON ds.extraction_id=x.id
                   LEFT JOIN embeddings e ON e.project_id=p.id
                     AND e.owner_table='document_segments' AND e.owner_id=ds.id::text
                     AND e.model=%s
                   LEFT JOIN LATERAL (
                     SELECT se.status FROM document_status_events se
                     WHERE se.version_id=v.id ORDER BY se.created_at DESC,se.id DESC LIMIT 1
                   ) status ON true
                   WHERE p.slug=%s
                   GROUP BY d.id,s.title,v.version_number,v.id,x.id,x.extraction_number,x.status,
                     x.segment_count,status.status,dh.version_id,h.extraction_id,
                     v.original_sha256,v.original_size_bytes
                   ORDER BY v.version_number DESC,x.extraction_number DESC LIMIT 500""",
                (match.group(1), MODEL_KEY, project),
            )
            rows = cursor.fetchall()
        if not rows:
            raise EmbedError("Document source or project was not found")
        versions = [
            {
                "version": int(row[2]),
                "version_id": str(row[3]),
                "extraction_id": str(row[4]) if row[4] is not None else None,
                "extraction_version": int(row[5]),
                "extraction_status": row[6],
                "segments": int(row[7] or 0),
                "document_status": row[8] or "undetermined",
                "is_current_version": bool(row[9]),
                "is_current_extraction": bool(row[10]),
                "nonempty": int(row[11] or 0),
                "embeddings": int(row[12] or 0),
                "nonempty_without_embeddings": max(0, int(row[11] or 0) - int(row[12] or 0)),
                "original_sha256": row[13],
                "original_size_bytes": int(row[14]),
            }
            for row in rows if row[2] is not None and row[4] is not None
        ]
        grouped: dict[int, dict[str, Any]] = {}
        for extraction in versions:
            original_version = extraction["version"]
            group = grouped.setdefault(original_version, {
                "version": original_version,
                "version_id": extraction["version_id"],
                "is_current": extraction["is_current_version"],
                "document_status": extraction["document_status"],
                "extractions": [],
            })
            group["extractions"].append({
                key: extraction[key] for key in (
                    "extraction_version", "extraction_id", "extraction_status",
                    "segments", "nonempty", "embeddings", "nonempty_without_embeddings",
                    "original_sha256", "original_size_bytes",
                )
            })
            if extraction["is_current_version"] and extraction["is_current_extraction"]:
                group.update({key: extraction[key] for key in (
                    "extraction_id", "extraction_version", "extraction_status", "segments",
                    "nonempty", "embeddings", "nonempty_without_embeddings",
                    "original_sha256", "original_size_bytes",
                )})
        versions = [grouped[key] for key in sorted(grouped, reverse=True)]
        current = next((item for item in versions if item["is_current"]), None)
        return {
            "source_id": source_id,
            "project": project,
            "document_id": str(rows[0][0]),
            "title": str(rows[0][1]),
            "current_version": current["version"] if current else None,
            "versions": versions,
            "versions_truncated": len(rows) == 500,
        }
    finally:
        conn.close()


def embed_document(
    source_id: str,
    *,
    project: str,
    principal: str,
    version: int | None = None,
    extraction_version: int | None = None,
    extraction_id: str | None = None,
    limit: int | None = None,
    env_path: Path = config_path("knowledge.conf"),
    policy_path: Path = config_path("project-access.json"),
    api_env_path: Path = config_path("provider-credentials.env"),
    proxy_env_path: Path = config_path("provider-proxies.env"),
    provider_profile: str = "gemini_embed",
    embedding_call: Callable[[list[str]], tuple[list[list[float]], int | None]] | None = None,
    report_path: Path | None = None,
    sleep: Callable[[float], None] = time.sleep,
    jitter: Callable[[float], float] = lambda seconds: random.uniform(seconds * 0.8, seconds * 1.2),
) -> dict[str, Any]:
    """Embed one source's current extraction, or an explicitly selected version.

    Database reads are paged by segment ID. Provider requests run outside
    transactions, and the segment hash is checked again before each write.
    """
    match = SOURCE_RE.fullmatch(source_id) if isinstance(source_id, str) else None
    if match is None:
        raise EmbedError("Document source ID is invalid")
    if not isinstance(project, str) or not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", project):
        raise EmbedError("Document project is invalid")
    if not valid_principal(principal):
        raise EmbedError("Document project access was denied")
    if version is not None and (type(version) is not int or version < 1):
        raise EmbedError("Document version must be a positive integer")
    if extraction_version is not None and (
        type(extraction_version) is not int or extraction_version < 1
    ):
        raise EmbedError("Document extraction version must be a positive integer")
    if extraction_id is not None:
        try:
            extraction_id = str(uuid.UUID(extraction_id))
        except (ValueError, TypeError, AttributeError):
            raise EmbedError("Document extraction identifier is invalid") from None
    if limit is not None and (type(limit) is not int or not 1 <= limit <= MAX_DOCUMENT_SEGMENTS):
        raise EmbedError("Document embedding limit is invalid")

    started = time.monotonic()
    client = None
    try:
        db_config = _required_env(env_path)
    except Exception as exc:
        if client is not None:
            client.close()
        if isinstance(exc, EmbedError):
            raise
        raise EmbedError(f"Cannot read knowledge database settings ({type(exc).__name__})") from exc

    conn = None
    lock_acquired = False
    run_id: str | None = None
    version_row: tuple[Any, ...] | None = None
    after_id: int | None = None
    counters = {
        "selected": 0,
        "inserted": 0,
        "updated_vectors": 0,
        "skipped_existing": 0,
        "skipped_empty": 0,
        "skipped_changed": 0,
    }
    report: dict[str, Any] = {
        "status": "running",
        "source_id": source_id,
        "project": project,
        "model": MODEL_KEY,
        **counters,
    }
    lock_key = f"kiber-document-import:{project}:{match.group(1)}"
    try:
        conn = _connect(db_config)
        with conn.transaction(), conn.cursor() as cursor:
            cursor.execute("SELECT pg_try_advisory_lock(hashtextextended(%s, 0))", (lock_key,))
            lock_acquired = bool(cursor.fetchone()[0])
            if not lock_acquired:
                raise EmbedError("Document source is busy")
            cursor.execute(
                """SELECT p.id, d.id, dv.id, dv.version_number, de.id,
                          de.extraction_number,
                          dv.original_sha256, de.text_sha256, de.status
                   FROM projects p
                   JOIN sources so ON so.project_id=p.id AND so.kind='document'
                     AND so.external_id=%s
                   JOIN documents d ON d.source_id=so.id
                     AND d.doc_type='report' AND d.meta->>'kiber_document'='true'
                   JOIN document_heads dh ON dh.document_id=d.id
                   JOIN document_versions dv ON dv.document_id=d.id
                     JOIN document_extractions de ON de.version_id=dv.id
                     LEFT JOIN document_extraction_heads eh ON eh.version_id=dv.id
                   WHERE p.slug=%s
                     AND (%s::integer IS NULL OR dv.version_number=%s::integer)
                     AND ((%s::uuid IS NULL AND %s::integer IS NULL
                           AND eh.extraction_id=de.id)
                       OR (%s::uuid IS NULL AND %s::integer IS NOT NULL
                           AND de.extraction_number=%s::integer)
                       OR (%s::uuid IS NOT NULL AND de.id=%s::uuid))
                     AND (%s::integer IS NULL OR de.extraction_number=%s::integer)
                     AND (%s::integer IS NOT NULL OR dh.version_id=dv.id)
                   ORDER BY dv.version_number DESC LIMIT 1""",
                (match.group(1), project, version, version, extraction_id,
                 extraction_version, extraction_id, extraction_version,
                 extraction_version, extraction_id, extraction_id,
                 extraction_version, extraction_version, version),
            )
            version_row = cursor.fetchone()
            if version_row is None:
                raise EmbedError("Document source or version was not found")
            policy = read_project_access_policy(policy_path)
            if not has_project_access(
                conn,
                principal=principal,
                project=project,
                minimum_role="manager",
                policy=policy,
            ):
                raise EmbedError("Document project access was denied")
            if version_row[8] not in {"complete", "partial"}:
                raise EmbedError("Document extraction is not available for embeddings")
            project_id, document_id, version_id, version_number, extraction_id = map(
                str, version_row[:5]
            )
            cursor.execute(
                """SELECT id, checkpoint FROM runs
                   WHERE project_id=%s::uuid AND kind='document_embed'
                     AND status IN ('running','failed')
                     AND checkpoint->>'source_id'=%s
                     AND checkpoint->>'version_id'=%s
                     AND checkpoint->>'extraction_id'=%s
                     AND checkpoint->>'model'=%s
                   ORDER BY started_at DESC LIMIT 1""",
                (project_id, source_id, version_id, extraction_id, MODEL_KEY),
            )
            previous = cursor.fetchone()
            if previous is None:
                initial = {
                    "source_id": source_id,
                    "document_id": document_id,
                    "version_id": version_id,
                    "version": int(version_number),
                    "extraction_version": int(version_row[5]),
                    "extraction_id": extraction_id,
                    "model": MODEL_KEY,
                    "last_segment_id": None,
                    **counters,
                }
                cursor.execute(
                    """INSERT INTO runs(project_id,kind,status,checkpoint)
                       VALUES(%s::uuid,'document_embed','running',%s::jsonb) RETURNING id""",
                    (project_id, json.dumps(initial, separators=(",", ":"))),
                )
                created = cursor.fetchone()
                if created is None:
                    raise EmbedError("Could not create document embedding run")
                run_id = str(created[0])
                resume = initial
            else:
                run_id = str(previous[0])
                resume = _decode_checkpoint(previous[1])
                if resume.get("model") != MODEL_KEY:
                    raise EmbedError("Document embedding checkpoint model changed")
            after_value = resume.get("last_segment_id")
            after_id = int(after_value) if after_value is not None else None
            for key in counters:
                counters[key] = int(resume.get(key, 0))

        if embedding_call is None:
            settings = load_provider_settings(api_env_path, proxy_env_path, profile=provider_profile)
            client = create_client(settings)

        while limit is None or counters["selected"] < limit:
            remaining = BATCH_SIZE if limit is None else min(BATCH_SIZE, limit - counters["selected"])
            with conn.transaction(), conn.cursor() as cursor:
                cursor.execute(
                    """SELECT ds.id, ds.seq, ds.text, ds.content_hash,
                              EXISTS (
                                SELECT 1 FROM embeddings e
                                WHERE e.project_id=%s::uuid
                                  AND e.owner_table='document_segments'
                                  AND e.owner_id=ds.id::text AND e.model=%s
                                  AND e.content_hash=ds.content_hash
                              ) AS has_embedding
                       FROM document_segments ds
                       WHERE ds.extraction_id=%s::uuid
                         AND (%s::bigint IS NULL OR ds.id>%s::bigint)
                       ORDER BY ds.id LIMIT %s""",
                    (project_id, MODEL_KEY, extraction_id, after_id, after_id, remaining),
                )
                rows = cursor.fetchall()
            if not rows:
                break

            pending = [row for row in rows if row[2].strip() and not row[4]]
            newly_existing = sum(1 for row in rows if row[2].strip() and row[4])
            newly_empty = sum(1 for row in rows if not row[2].strip())
            vectors: list[list[float]] = []
            if pending:
                current_policy = read_project_access_policy(policy_path)
                with conn.transaction(), conn.cursor() as cursor:
                    if not has_project_access(
                        conn,
                        principal=principal,
                        project=project,
                        minimum_role="manager",
                        policy=current_policy,
                    ):
                        raise EmbedError("Document project access was denied")
                    cursor.execute(
                        """SELECT 1 FROM documents d JOIN sources s ON s.id=d.source_id
                           WHERE d.id=%s::uuid AND s.project_id=%s::uuid
                             AND s.kind='document' AND s.external_id=%s""",
                        (version_row[1], project_id, match.group(1)),
                    )
                    if cursor.fetchone() is None:
                        raise EmbedError("Document source is no longer available")
                texts = [row[2] for row in pending]
                if embedding_call is None:
                    vectors, _ = _embed_resilient(
                        client, texts, sleep=sleep, jitter=jitter
                    )
                else:
                    vectors, _ = embedding_call(texts)
                if len(vectors) != len(pending):
                    raise EmbedError("Embedding provider returned an unexpected vector count")

            inserted_here = updated_here = skipped_changed = skipped_conflict = 0
            current_policy = read_project_access_policy(policy_path)
            with conn.transaction(), conn.cursor() as cursor:
                if not has_project_access(
                    conn,
                    principal=principal,
                    project=project,
                    minimum_role="manager",
                    policy=current_policy,
                ):
                    raise EmbedError("Document project access was denied")
                current = cursor.execute(
                    """SELECT 1 FROM document_extraction_heads
                       WHERE version_id=%s::uuid AND extraction_id=%s::uuid""",
                    (version_id, extraction_id),
                ).fetchone()
                if current is None:
                    raise EmbedError("Document extraction changed during embedding")
                for row, vector in zip(pending, vectors, strict=True):
                    cursor.execute(
                        "SELECT content_hash FROM document_segments WHERE id=%s",
                        (row[0],),
                    )
                    stored = cursor.fetchone()
                    if stored is None or stored[0] != row[3]:
                        skipped_changed += 1
                        continue
                    cursor.execute(
                        """INSERT INTO embeddings
                             (project_id,owner_table,owner_id,model,embedding,content_hash)
                           VALUES(%s::uuid,'document_segments',%s,%s,%s::vector,%s)
                           ON CONFLICT(owner_table,owner_id,model) DO UPDATE
                             SET embedding=EXCLUDED.embedding,
                                 content_hash=EXCLUDED.content_hash
                             WHERE embeddings.content_hash IS DISTINCT FROM EXCLUDED.content_hash
                           RETURNING (xmax=0) AS inserted""",
                        (project_id, str(row[0]), MODEL_KEY,
                         json.dumps(vector, separators=(",", ":")), row[3]),
                    )
                    outcome = cursor.fetchone()
                    if outcome is None:
                        skipped_conflict += 1
                    elif outcome[0]:
                        inserted_here += 1
                    else:
                        updated_here += 1
                counters["selected"] += len(rows)
                counters["inserted"] += inserted_here
                counters["updated_vectors"] += updated_here
                counters["skipped_existing"] += newly_existing + skipped_conflict
                counters["skipped_empty"] += newly_empty
                counters["skipped_changed"] += skipped_changed
                after_id = int(rows[-1][0])
                checkpoint = {
                    "source_id": source_id,
                    "document_id": document_id,
                    "version_id": version_id,
                    "version": int(version_number),
                    "extraction_id": extraction_id,
                    "model": MODEL_KEY,
                    "last_segment_id": after_id,
                    **counters,
                }
                cursor.execute(
                    "UPDATE runs SET status='running',checkpoint=%s::jsonb,error=NULL,finished_at=NULL "
                    "WHERE id=%s::uuid",
                    (json.dumps(checkpoint, separators=(",", ":")), run_id),
                )
            report.update({
                **counters,
                "run_id": run_id,
                "document_id": document_id,
                "version_id": version_id,
                "version": int(version_number),
                "extraction_id": extraction_id,
                "duration_seconds": round(time.monotonic() - started, 3),
            })
            _report(report_path, report)

        if run_id is None or version_row is None:
            raise EmbedError("Document embedding run was not initialized")
        final_checkpoint = {
            "source_id": source_id,
            "document_id": document_id,
            "version_id": version_id,
            "version": int(version_number),
            "extraction_id": extraction_id,
            "model": MODEL_KEY,
            "last_segment_id": after_id,
            **counters,
        }
        with conn.transaction(), conn.cursor() as cursor:
            cursor.execute(
                "UPDATE runs SET status='done',checkpoint=%s::jsonb,finished_at=now(),error=NULL "
                "WHERE id=%s::uuid",
                (json.dumps(final_checkpoint, separators=(",", ":")), run_id),
            )
        report.update({**counters, "status": "complete", "run_id": run_id,
                       "document_id": document_id, "version_id": version_id,
                       "version": int(version_number), "extraction_id": extraction_id,
                       "duration_seconds": round(time.monotonic() - started, 3)})
        _report(report_path, report)
        return report
    except Exception as exc:
        from kiber_analyst.routing import PermanentProviderError, WaitForQuota
        from kiber_analyst.worker import JobCancelled

        if isinstance(exc, (WaitForQuota, JobCancelled, PermanentProviderError)):
            raise
        if conn is not None and run_id is not None:
            try:
                checkpoint = {
                    "source_id": source_id,
                    "version_id": str(version_row[2]) if version_row else None,
                    "extraction_id": str(version_row[4]) if version_row else None,
                    "model": MODEL_KEY,
                    "last_segment_id": after_id,
                    **counters,
                }
                safe_error = str(exc) if isinstance(exc, EmbedError) else _safe_db_message(exc)
                with conn.transaction(), conn.cursor() as cursor:
                    cursor.execute(
                        "UPDATE runs SET status='failed',checkpoint=%s::jsonb,error=%s,finished_at=now() "
                        "WHERE id=%s::uuid",
                        (json.dumps(checkpoint, separators=(",", ":")), safe_error, run_id),
                    )
            except Exception:
                pass
        report.update({"status": "failed", **counters, "run_id": run_id})
        _report(report_path, report)
        if isinstance(exc, EmbedError):
            raise
        if isinstance(exc, ProviderError):
            raise EmbedError(f"Document embedding provider failed ({type(exc).__name__})") from exc
        raise EmbedError(_safe_db_message(exc)) from exc
    finally:
        if conn is not None:
            if lock_acquired:
                try:
                    with conn.transaction(), conn.cursor() as cursor:
                        cursor.execute("SELECT pg_advisory_unlock(hashtextextended(%s, 0))", (lock_key,))
                except Exception:
                    pass
            conn.close()
        if client is not None:
            client.close()
