-- 0011_markdown_extractions
-- Preserve Markdown's structure-aware parser identity in extraction history.

ALTER TABLE document_extractions
  DROP CONSTRAINT document_extractions_parser_name_check;

ALTER TABLE document_extractions
  ADD CONSTRAINT document_extractions_parser_name_check
  CHECK (parser_name IN ('utf8-text', 'utf8-markdown', 'pypdf', 'python-docx'))
  NOT VALID;

ALTER TABLE document_extractions
  VALIDATE CONSTRAINT document_extractions_parser_name_check;

INSERT INTO schema_migrations(version) VALUES ('0011_markdown_extractions')
ON CONFLICT DO NOTHING;
