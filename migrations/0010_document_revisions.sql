-- 0010_document_revisions
-- Immutable original revisions, extraction runs, and version-scoped text.

CREATE UNIQUE INDEX IF NOT EXISTS uq_managed_document_source
  ON documents (source_id)
  WHERE doc_type = 'report' AND meta->>'kiber_document' = 'true';

CREATE TABLE document_versions (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  document_id uuid NOT NULL REFERENCES documents(id) ON DELETE RESTRICT,
  version_number integer NOT NULL CHECK (version_number > 0),
  original_sha256 text NOT NULL CHECK (original_sha256 ~ '^[0-9a-f]{64}$'),
  original_size_bytes bigint NOT NULL CHECK (original_size_bytes >= 0),
  media_type text NOT NULL CHECK (media_type IN ('text/plain', 'text/markdown', 'application/pdf',
    'application/vnd.openxmlformats-officedocument.wordprocessingml.document')),
  storage_key text NOT NULL CHECK (
    storage_key <> '' AND storage_key !~ '(^/|(^|/)\.\.?(/|$)|\\)'
  ),
  created_by text NOT NULL CHECK (created_by ~ '^[a-z0-9][a-z0-9_-]{0,39}$'),
  created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (document_id, version_number),
  UNIQUE (document_id, original_sha256),
  UNIQUE (document_id, id)
);

CREATE TABLE document_heads (
  document_id uuid PRIMARY KEY REFERENCES documents(id) ON DELETE RESTRICT,
  version_id uuid NOT NULL UNIQUE,
  updated_at timestamptz NOT NULL DEFAULT now(),
  FOREIGN KEY (document_id, version_id)
    REFERENCES document_versions(document_id, id) ON DELETE RESTRICT
);

CREATE TABLE document_extractions (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  version_id uuid NOT NULL REFERENCES document_versions(id) ON DELETE RESTRICT,
  extraction_number integer NOT NULL CHECK (extraction_number > 0),
  parser_name text NOT NULL CHECK (parser_name IN ('utf8-text', 'pypdf', 'python-docx')),
  parser_version text NOT NULL CHECK (parser_version <> ''),
  parameters_sha256 text NOT NULL CHECK (parameters_sha256 ~ '^[0-9a-f]{64}$'),
  text_sha256 text NOT NULL CHECK (text_sha256 ~ '^[0-9a-f]{64}$'),
  status text NOT NULL CHECK (status IN ('complete', 'partial')),
  segment_count integer NOT NULL CHECK (segment_count >= 0),
  incomplete jsonb NOT NULL DEFAULT '[]'::jsonb CHECK (jsonb_typeof(incomplete) = 'array'),
  created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (version_id, parser_name, parser_version, parameters_sha256),
  UNIQUE (version_id, extraction_number),
  UNIQUE (version_id, id)
);

CREATE TABLE document_extraction_heads (
  version_id uuid PRIMARY KEY REFERENCES document_versions(id) ON DELETE RESTRICT,
  extraction_id uuid NOT NULL UNIQUE,
  updated_at timestamptz NOT NULL DEFAULT now(),
  FOREIGN KEY (version_id, extraction_id)
    REFERENCES document_extractions(version_id, id) ON DELETE RESTRICT
);

CREATE TABLE document_segments (
  id bigserial PRIMARY KEY,
  extraction_id uuid NOT NULL REFERENCES document_extractions(id) ON DELETE RESTRICT,
  seq integer NOT NULL CHECK (seq >= 0),
  text text NOT NULL,
  content_hash text NOT NULL CHECK (content_hash ~ '^[0-9a-f]{64}$'),
  locator jsonb NOT NULL CHECK (jsonb_typeof(locator) = 'object'),
  tsv tsvector GENERATED ALWAYS AS (
    to_tsvector('russian'::regconfig, coalesce(text, ''))
  ) STORED,
  UNIQUE (extraction_id, seq)
);

CREATE INDEX idx_document_segments_tsv ON document_segments USING gin (tsv);
CREATE INDEX idx_document_extractions_version ON document_extractions(version_id, created_at DESC);

CREATE TABLE document_status_events (
  id bigserial PRIMARY KEY,
  version_id uuid NOT NULL REFERENCES document_versions(id) ON DELETE RESTRICT,
  status text NOT NULL CHECK (status IN ('undetermined', 'proposal', 'approved')),
  changed_by text NOT NULL CHECK (changed_by ~ '^[a-z0-9][a-z0-9_-]{0,39}$'),
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX idx_document_status_events_latest
  ON document_status_events(version_id, created_at DESC, id DESC);

GRANT SELECT, INSERT ON document_versions, document_extractions, document_segments,
  document_status_events TO knowledge_app;
GRANT SELECT, INSERT, UPDATE ON document_heads, document_extraction_heads TO knowledge_app;
GRANT USAGE, SELECT ON SEQUENCE document_segments_id_seq, document_status_events_id_seq
  TO knowledge_app;
GRANT SELECT ON document_versions, document_heads, document_extractions,
  document_extraction_heads, document_segments, document_status_events TO knowledge_reader;

INSERT INTO schema_migrations(version) VALUES ('0010_document_revisions')
ON CONFLICT DO NOTHING;
