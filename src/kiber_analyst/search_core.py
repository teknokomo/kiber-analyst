from __future__ import annotations

import hashlib
import json
import math
import re
import uuid
from datetime import date
from typing import Any

from kiber_analyst.embedding_contract import MODEL_KEY
from kiber_analyst.errors import SearchError
from kiber_analyst.telegram_source import parse_telegram_source

DOCUMENT_SOURCE_RE = re.compile(r"document:([a-z0-9][a-z0-9._-]{0,62})\Z")

SEARCH_SQL = """
WITH query_args AS (
  SELECT websearch_to_tsquery('russian', %(query)s) AS tsq,
         %(vector)s::vector AS query_vector
),
search_units AS (
  SELECT
    'segment:' || s.id::text AS unit_key,
    'segment'::text AS source,
    s.id AS segment_id,
    NULL::bigint AS asr_segment_id,
    s.document_id,
    s.text,
    s.content_hash AS segment_content_hash,
    s.tsv,
    s.posted_at,
    COALESCE(NULLIF(s.speaker, ''), NULLIF(s.meta->>'author_id', ''),
             NULLIF(s.meta->>'sender_id', ''), 'Unknown') AS author,
    s.meta,
    s.meta->>'url' AS url,
    NULL::bigint AS start_ms,
    NULL::bigint AS end_ms,
    NULL::uuid AS asr_run_id,
    so.kind AS source_kind,
    p.id AS project_id,
    p.slug AS project_slug,
    (CASE WHEN so.kind = 'telegram'
      THEN CASE WHEN s.meta->>'topic_id' IS NULL
           THEN ('telegram:' || so.external_id || ':group')
           ELSE ('telegram:' || so.external_id || ':topic:' || (s.meta->>'topic_id')) END
      ELSE (so.kind || ':' || so.external_id) END) AS source_id,
    so.external_id AS chat_id,
    CASE WHEN so.kind = 'telegram' THEN p.title
         ELSE COALESCE(so.title, so.external_id) END AS chat_title,
    s.meta->>'topic_id' AS topic_id,
    COALESCE(s.meta->>'topic_title', d.meta->>'topic_title') AS topic_title,
    COALESCE(s.meta->>'message_id', split_part(s.external_ref, ':', 3)) AS message_id,
    s.thread_ref AS thread_ref,
    (CASE WHEN s.item_kind IS NOT NULL THEN s.external_ref END) AS item_ref,
    s.parent_external_ref AS parent_ref,
    s.item_kind AS item_kind,
    d.meta->>'state' AS state,
    d.meta->'labels' AS labels,
    NULL::uuid AS document_version_id,
    NULL::integer AS document_version,
    NULL::uuid AS document_extraction_id,
    NULL::integer AS document_extraction_version,
    NULL::text AS document_status,
    NULL::jsonb AS locator
  FROM segments s
  JOIN documents d ON d.id = s.document_id
  JOIN sources so ON so.id = d.source_id
  JOIN projects p ON p.id = so.project_id

  UNION ALL

  SELECT
    'asr:' || a.id::text AS unit_key,
    'asr'::text AS source,
    s.id AS segment_id,
    a.id AS asr_segment_id,
    s.document_id,
    a.text,
    s.content_hash AS segment_content_hash,
    a.tsv,
    s.posted_at,
    COALESCE(NULLIF(s.speaker, ''), NULLIF(s.meta->>'author_id', ''),
             NULLIF(s.meta->>'sender_id', ''), 'Unknown') AS author,
    s.meta,
    s.meta->>'url' AS url,
    a.start_ms,
    a.end_ms,
    a.run_id AS asr_run_id,
    so.kind AS source_kind,
    p.id AS project_id,
    p.slug AS project_slug,
    (CASE WHEN so.kind = 'telegram'
      THEN CASE WHEN s.meta->>'topic_id' IS NULL
           THEN ('telegram:' || so.external_id || ':group')
           ELSE ('telegram:' || so.external_id || ':topic:' || (s.meta->>'topic_id')) END
      ELSE (so.kind || ':' || so.external_id) END) AS source_id,
    so.external_id AS chat_id,
    CASE WHEN so.kind = 'telegram' THEN p.title
         ELSE COALESCE(so.title, so.external_id) END AS chat_title,
    s.meta->>'topic_id' AS topic_id,
    COALESCE(s.meta->>'topic_title', d.meta->>'topic_title') AS topic_title,
    COALESCE(s.meta->>'message_id', split_part(s.external_ref, ':', 3)) AS message_id,
    s.thread_ref AS thread_ref,
    (CASE WHEN s.item_kind IS NOT NULL THEN s.external_ref END) AS item_ref,
    s.parent_external_ref AS parent_ref,
    s.item_kind AS item_kind,
    d.meta->>'state' AS state,
    d.meta->'labels' AS labels,
    NULL::uuid AS document_version_id,
    NULL::integer AS document_version,
    NULL::uuid AS document_extraction_id,
    NULL::integer AS document_extraction_version,
    NULL::text AS document_status,
    NULL::jsonb AS locator
  FROM asr_segments a
  JOIN asr_runs ar ON ar.id = a.run_id
    AND ar.status IN ('done', 'partial')
  JOIN asr_results r ON r.run_id = a.run_id
    AND r.external_ref = a.external_ref
    AND r.status = 'complete'
  JOIN segments s ON s.external_ref = a.external_ref
  JOIN documents d ON d.id = s.document_id
  JOIN sources so ON so.id = d.source_id
  JOIN projects p ON p.id = so.project_id
    AND p.id = ar.project_id
  WHERE btrim(a.text) <> ''

  UNION ALL

  SELECT
    'document-segment:' || ds.id::text AS unit_key,
    'document'::text AS source,
    ds.id AS segment_id,
    NULL::bigint AS asr_segment_id,
    d.id AS document_id,
    ds.text,
    ds.content_hash AS segment_content_hash,
    ds.tsv,
    dv.created_at AS posted_at,
    dv.created_by AS author,
    d.meta AS meta,
    so.url AS url,
    NULL::bigint AS start_ms,
    NULL::bigint AS end_ms,
    NULL::uuid AS asr_run_id,
    so.kind AS source_kind,
    p.id AS project_id,
    p.slug AS project_slug,
    'document:' || so.external_id AS source_id,
    so.external_id AS chat_id,
    COALESCE(so.title, d.meta->>'title', so.external_id) AS chat_title,
    NULL::text AS topic_id,
    NULL::text AS topic_title,
    NULL::text AS message_id,
    NULL::text AS thread_ref,
    NULL::text AS item_ref,
    NULL::text AS parent_ref,
    NULL::text AS item_kind,
    COALESCE(status.status, 'undetermined') AS state,
    NULL::jsonb AS labels,
    dv.id AS document_version_id,
    dv.version_number AS document_version,
    de.id AS document_extraction_id,
    de.extraction_number AS document_extraction_version,
    COALESCE(status.status, 'undetermined') AS document_status,
    ds.locator AS locator
  FROM document_segments ds
  JOIN document_extractions de ON de.id = ds.extraction_id
  LEFT JOIN document_extraction_heads eh ON eh.version_id = de.version_id
  JOIN document_versions dv ON dv.id = de.version_id
  JOIN document_heads dh
    ON dh.document_id = dv.document_id
   AND (dh.version_id = dv.id OR %(document_version)s::integer IS NOT NULL)
  JOIN documents d ON d.id = dv.document_id
  JOIN sources so ON so.id = d.source_id AND so.kind = 'document'
  JOIN projects p ON p.id = so.project_id
  LEFT JOIN LATERAL (
    SELECT e.status
    FROM document_status_events e
    WHERE e.version_id = dv.id
    ORDER BY e.created_at DESC, e.id DESC
    LIMIT 1
  ) status ON true
  WHERE d.meta->>'kiber_document' = 'true'
    AND ((%(document_extraction_version)s::integer IS NULL AND eh.extraction_id=de.id)
      OR de.extraction_number=%(document_extraction_version)s::integer)
),
base AS (
  SELECT u.*
  FROM search_units u
  WHERE u.project_slug = %(project)s
    AND (%(source)s::text IS NULL OR u.source = %(source)s::text)
    AND (%(source_kind)s::text IS NULL OR u.source_kind = %(source_kind)s::text)
    AND (%(date_from)s::date IS NULL OR u.posted_at >=
         (%(date_from)s::date::timestamp AT TIME ZONE 'Europe/Moscow'))
    AND (%(date_to)s::date IS NULL OR u.posted_at <
         ((%(date_to)s::date + 1)::timestamp AT TIME ZONE 'Europe/Moscow'))
    AND (%(author)s::text IS NULL OR u.author ILIKE '%%' || %(author)s::text || '%%')
    AND (%(topic)s::text IS NULL OR u.meta->>'topic_id' = %(topic)s::text)
    AND (%(document_id)s::uuid IS NULL OR u.document_id = %(document_id)s::uuid)
    AND (%(document_status)s::text IS NULL OR
         (u.source = 'document' AND u.document_status = %(document_status)s::text))
    AND (%(document_version)s::integer IS NULL OR
         (u.source = 'document' AND u.document_version = %(document_version)s::integer))
    AND (
      %(principal)s::text IS NULL
      OR u.project_slug = ANY(%(policy_projects)s::text[])
      OR EXISTS (
        SELECT 1 FROM project_access pa
        WHERE pa.project_id=u.project_id AND pa.principal=%(principal)s::text
          AND pa.role IN ('reader','manager','owner')
      )
    )
    AND (%(source_id)s::text IS NULL OR u.source_id = %(source_id)s::text OR
         (%(source_id)s::text ~ '^telegram:-?[1-9][0-9]{0,18}:group$'
          AND u.source_kind = 'telegram'
          AND u.chat_id = split_part(%(source_id)s::text, ':', 2)))
),
lexical_rank AS (
  SELECT b.unit_key,
         row_number() OVER (
           ORDER BY ts_rank_cd(b.tsv, q.tsq) DESC, b.unit_key
         ) AS position
  FROM base b CROSS JOIN query_args q
  WHERE b.tsv @@ q.tsq
),
semantic_rank AS (
  SELECT b.unit_key,
         row_number() OVER (
           ORDER BY e.embedding <=> q.query_vector, b.unit_key
         ) AS position
  FROM base b
  JOIN embeddings e
    ON e.project_id = b.project_id
   AND e.model = %(model)s
   AND e.owner_table = CASE
         WHEN b.source = 'asr' THEN 'asr_segments'
         WHEN b.source = 'document' THEN 'document_segments'
         ELSE 'segments'
       END
   AND e.owner_id = CASE
         WHEN b.source = 'asr' THEN b.asr_segment_id::text
         ELSE b.segment_id::text
       END
   -- External items are ranked only by a vector built from their current
   -- text; a stale vector must not compete until the segment is re-embedded.
   -- Telegram and ASR rows (item_kind IS NULL) keep their previous behavior.
   AND (
     (b.source = 'document' AND e.content_hash = b.segment_content_hash)
     OR (b.source <> 'document' AND (b.item_kind IS NULL OR e.content_hash = b.segment_content_hash))
   )
  CROSS JOIN query_args q
  WHERE q.query_vector IS NOT NULL
),
rank_contributions AS (
  SELECT unit_key, 1.0 / (60 + position) AS contribution FROM lexical_rank
  UNION ALL
  SELECT unit_key, 1.0 / (60 + position) AS contribution FROM semantic_rank
),
fused AS (
  SELECT unit_key, sum(contribution) AS score
  FROM rank_contributions
  GROUP BY unit_key
)
SELECT b.source, b.segment_id, b.asr_segment_id, b.document_id,
       b.asr_run_id, b.start_ms, b.end_ms, fused.score, b.text, b.url,
       b.posted_at, b.author, b.source_kind, b.project_slug,
       b.source_id, b.chat_id, b.chat_title, b.topic_id, b.topic_title, b.message_id,
       b.thread_ref, b.item_ref, b.parent_ref, b.item_kind, b.state, b.labels
       , b.document_version_id, b.document_version, b.document_extraction_id,
       b.document_status, b.locator, b.document_extraction_version
FROM fused
JOIN base b USING (unit_key)
ORDER BY fused.score DESC, b.unit_key
LIMIT %(limit)s
"""


def _timecode(milliseconds: int | None) -> str | None:
    if milliseconds is None:
        return None
    hours, remainder = divmod(milliseconds, 3_600_000)
    minutes, remainder = divmod(remainder, 60_000)
    seconds, millis = divmod(remainder, 1_000)
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}.{millis:03d}"


def execute_search(
    conn: Any,
    query: str,
    *,
    project: str,
    vector: list[float] | None,
    limit: int = 10,
    source_kind: str | None = None,
    source: str | None = None,
    date_from: date | None = None,
    date_to: date | None = None,
    author: str | None = None,
    topic: str | None = None,
    source_id: str | None = None,
    document_id: str | None = None,
    document_version: int | None = None,
    document_status: str | None = None,
    document_extraction_version: int | None = None,
    degraded_reason: str | None = None,
    principal: str | None = None,
    policy_projects: tuple[str, ...] | list[str] = (),
) -> dict[str, Any]:
    """Run the shared parameterized FTS/vector query on a caller-owned connection."""
    normalized_query = query.strip()
    if not normalized_query:
        raise SearchError("Search query cannot be empty")
    if not project or len(project) > 128:
        raise SearchError("Project is invalid")
    if source not in {None, "segment", "asr", "document"}:
        raise SearchError("Source must be all, segment, asr, or document")
    if document_id is not None:
        try:
            document_id = str(uuid.UUID(document_id))
        except (ValueError, TypeError, AttributeError):
            raise SearchError("Document ID is invalid") from None
    if document_version is not None and (type(document_version) is not int or document_version < 1):
        raise SearchError("Document version must be a positive integer")
    if document_status not in {None, "undetermined", "proposal", "approved"}:
        raise SearchError("Document status is invalid")
    if document_extraction_version is not None and (
        type(document_extraction_version) is not int or document_extraction_version < 1
    ):
        raise SearchError("Document extraction version must be a positive integer")
    if principal is not None:
        from kiber_analyst.project_access import valid_principal

        if not valid_principal(principal):
            raise SearchError("Project principal is invalid")
    if not isinstance(policy_projects, (list, tuple)) or any(
        not isinstance(item, str) or not item or len(item) > 128 for item in policy_projects
    ):
        raise SearchError("Project access scope is invalid")
    if source_kind not in {
        None,
        "telegram",
        "document",
        "web",
        "video",
        "github",
        "gitlab",
        "gitverse",
    }:
        raise SearchError("Source kind is invalid")
    external_source = None
    document_external_id = None
    if source_id is not None:
        if not isinstance(source_id, str) or len(source_id) > 200:
            raise SearchError("Source ID is invalid")
        from kiber_analyst.connectors.source_ids import parse_source_id

        external_source = parse_source_id(source_id)
        telegram_source = parse_telegram_source(source_id)
        document_match = DOCUMENT_SOURCE_RE.fullmatch(source_id)
        document_external_id = document_match.group(1) if document_match else None
        if external_source is None and telegram_source is None and document_external_id is None:
            raise SearchError("Source ID is invalid")
    if type(limit) is not int or not 1 <= limit <= 100:
        raise SearchError("Limit must be between 1 and 100")
    if date_from and date_to and date_from > date_to:
        raise SearchError("Date from must not be later than date to")
    if vector is not None:
        if len(vector) != 1536 or any(not math.isfinite(float(item)) for item in vector):
            raise SearchError("Query vector is invalid")
        vector_json = json.dumps([float(item) for item in vector], separators=(",", ":"))
    else:
        vector_json = None
    try:
        with conn.cursor() as cursor:
            cursor.execute("SELECT id FROM projects WHERE slug = %s", (project,))
            if not cursor.fetchone():
                raise SearchError(f"Project {project!r} does not exist")
            if source_id is not None:
                if external_source is not None:
                    cursor.execute(
                        """SELECT 1 FROM sources so
                           JOIN projects p ON p.id = so.project_id
                           JOIN documents d ON d.source_id = so.id
                           WHERE p.slug = %s AND so.kind = %s
                             AND so.external_id = %s
                           LIMIT 1""",
                        (project, external_source.provider, external_source.external_id),
                    )
                    if not cursor.fetchone():
                        raise SearchError("External source does not exist")
                elif document_external_id is not None:
                    cursor.execute(
                        """SELECT 1 FROM sources so
                           JOIN projects p ON p.id=so.project_id
                           JOIN documents d ON d.source_id=so.id
                           WHERE p.slug=%s AND so.kind='document'
                             AND so.external_id=%s
                             AND d.meta->>'kiber_document'='true'
                           LIMIT 1""",
                        (project, document_external_id),
                    )
                    if not cursor.fetchone():
                        raise SearchError("Document source does not exist")
                else:
                    chat, topic_id = telegram_source
                    cursor.execute(
                        """SELECT 1 FROM sources so
                           JOIN projects p ON p.id = so.project_id
                           JOIN documents d ON d.source_id = so.id
                           WHERE p.slug = %s AND so.kind = 'telegram'
                             AND so.external_id = %s
                                 AND (%s::text IS NULL OR d.meta->>'topic_id' = %s::text)
                           LIMIT 1""",
                        (project, chat, topic_id, topic_id),
                    )
                    if not cursor.fetchone():
                        raise SearchError("Telegram source or topic does not exist")
            cursor.execute(
                SEARCH_SQL,
                {
                    "query": normalized_query,
                    "vector": vector_json,
                    "model": MODEL_KEY,
                    "project": project,
                    "source": source,
                    "source_kind": source_kind,
                    "date_from": date_from.isoformat() if date_from else None,
                    "date_to": date_to.isoformat() if date_to else None,
                    "author": author,
                    "topic": topic,
                    "principal": principal,
                    "policy_projects": list(policy_projects),
                    "source_id": source_id,
                    "document_id": document_id,
                    "document_version": document_version,
                    "document_extraction_version": document_extraction_version,
                    "document_status": document_status,
                    "limit": limit,
                },
            )
            rows = cursor.fetchall()
    except SearchError:
        raise
    except Exception as exc:
        sqlstate = getattr(exc, "sqlstate", None)
        suffix = f" SQLSTATE {sqlstate}" if isinstance(sqlstate, str) else ""
        raise SearchError(f"Knowledge search failed ({type(exc).__name__}{suffix})") from exc
    results = []
    for row in rows:
        start_ms = int(row[5]) if row[5] is not None else None
        results.append(
            {
                "source": row[0],
                "segment_id": int(row[1]),
                "asr_segment_id": int(row[2]) if row[2] is not None else None,
                "document_id": str(row[3]),
                "asr_run_id": str(row[4]) if row[4] is not None else None,
                "start_ms": start_ms,
                "end_ms": int(row[6]) if row[6] is not None else None,
                "timecode": _timecode(start_ms),
                "score": float(row[7]),
                "text": row[8],
                "url": row[9],
                "posted_at": row[10].isoformat() if row[10] is not None else None,
                "author": row[11],
                "source_kind": row[12],
                "project_slug": row[13],
                "source_id": row[14],
                "chat_id": row[15],
                "chat_title": row[16],
                "topic_id": row[17],
                "topic_title": row[18],
                "message_id": row[19],
                "provider": row[12],
                "thread_ref": row[20],
                "item_ref": row[21],
                "parent_ref": row[22],
                "item_kind": row[23],
                "state": row[24],
                "labels": row[25] if isinstance(row[25], list) else None,
            }
        )
        if row[0] == "document":
            results[-1].update(
                {
                    "document_version_id": str(row[26]),
                    "document_version": int(row[27]),
                    "document_extraction_id": str(row[28]),
                    "document_status": row[29],
                    "locator": row[30],
                    "document_extraction_version": int(row[31]),
                }
            )
    return {
        "query": normalized_query,
        "query_sha256": hashlib.sha256(normalized_query.encode("utf-8")).hexdigest(),
        "query_length": len(normalized_query),
        "mode": "hybrid" if vector is not None else "fts",
        "degraded": vector is None,
        "degraded_reason": degraded_reason,
        "results": results,
    }
