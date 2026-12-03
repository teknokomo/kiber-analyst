# Kiber-analyst

Kiber-analyst is a Python toolkit for importing structured source archives into a PostgreSQL knowledge base. It normalizes discussions and messages, tracks provenance, creates embeddings, and supports hybrid full-text/vector search. A read-only MCP server, durable job worker, and restricted broker are included for controlled integrations.

## Version 0.4.0 scope

This release covers:

- Telegram JSON ingestion (unchanged from 0.1.0): messages, service events, media metadata and `media_missing` reports.
- Read-only discussion connectors for **GitHub** (issues, pull requests, reviews, review comments, Discussions when GraphQL is available), **GitLab** (issues, notes, merge requests, discussions), and **GitVerse** (issues, comments, pull requests, reviews).
- A single normalized discussion model on top of `documents` + `segments`, with thread/item references, parent links, item kinds, revisions, and soft-deletion markers.
- Incremental sync with checkpoints and a five-minute overlap window; repeated runs are idempotent.
- Embeddings for non-empty discussion text, hybrid/FTS search, MCP search with provenance, and broker allowlisting for external sources.
- A configurable Telegram topic exporter and atomic publisher, including resumable media up to 4,000,000,000 bytes per file; Telegram CLI installation/session setup remains operator-managed.
- Project-scoped managed source control through the restricted broker: project and source discovery, project creation, source registration, dry-run, ingest, embeddings, status, retry, cancel and search.

Discussion connectors stay **read-only** against their providers: Kiber-analyst does not create, update or delete issues, comments, reviews, labels, or merges. Document intake supports TXT, Markdown, PDF and DOCX; OCR, diff analysis, webhooks, cross-provider deduplication, and UI remain out of scope.

## Requirements

- Python 3.12 or newer
- PostgreSQL with the schema migrations in `migrations/` for database-backed operations
- Provider credentials and network access are required for enabled external
  connector imports; they are optional for offline Telegram archive workflows.
  Embedding operations also require the configured embedding provider.

## Install

```bash
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install --upgrade pip
pip install -e .
kiber-analyst --version
kiber-analyst --help
```

Install only the extras needed for your workflow:

```bash
pip install -e '.[db]'          # PostgreSQL load and search
pip install -e '.[embedding]'   # embeddings and vector query support
pip install -e '.[connectors]'  # GitHub/GitLab/GitVerse HTTP connectors
pip install -e '.[mcp]'         # read-only MCP server
pip install -e '.[test]'        # tests and Ruff
pip install -e '.[documents]'   # TXT, Markdown, PDF and DOCX extraction
```

## Version 0.4.0 document workflow

Version 0.4.0 includes versioned document intake through a
restricted streaming transfer service. It keeps one logical document per
source and project, preserves original bytes and extraction revisions, and
supports status-aware search, historical citations and separate document
embeddings. New documents start as `undetermined`; default search includes
them and `proposal` documents. Only an explicit human status event can mark a
version `approved`.

Install the `documents`, `db`, and `embedding` extras as needed. Apply
`migrations/0010_document_revisions.sql` through the checksummed migration
runner. Configure the transfer service and exporter-side forced command from
the safe examples in `config/document-transfer-*.example.json`; the complete
two-account setup and exact upload/import/search commands are in
[`docs/ops/document-transfer.md`](docs/ops/document-transfer.md). Supported
formats are TXT, Markdown, PDF and DOCX. OCR and other formats are not
implemented. Apply the other applicable checksummed migrations, including
`0009_project_access.sql` and `0011_markdown_extractions.sql`.

## Parse a synthetic export

The example contains invented messages and no media or credentials. Copy it before running because parsing writes normalized output beside the input.

```bash
workdir="$(mktemp -d)"
cp -R examples/synthetic/archive-job "$workdir/job"
kiber-analyst telegram parse --job "$workdir/job"
cat "$workdir/job/normalized/manifest.json"
```

The prepared example records are in `examples/synthetic/telegram-topic/`. They demonstrate the message, service-event, and manifest shapes without requiring an account or external service.

## Main workflow

1. Fetch an archive from a location configured for your environment, or unpack it yourself. Fetch requires an explicit archive URI and chat identifier; it has no embedded archive or source defaults.
2. Parse `result.json` into normalized JSONL and a report.
3. Review hashes, source scope, media references, and missing-media counts.
4. Load into PostgreSQL only after applying the matching migrations with an appropriately privileged database role.
5. Optionally create embeddings and run hybrid search.
6. Use the read-only MCP process or restricted broker when an agent needs bounded access.

For Telegram account setup, per-file media limits, export resume, staging, and the
handoff to the restricted broker, see [Telegram export and transfer](docs/telegram-export.md).

## External discussions (GitHub, GitLab, GitVerse)

Set a read-only provider token in the environment (`KIBER_GITHUB_TOKEN`,
`KIBER_GITLAB_TOKEN`, `KIBER_GITVERSE_TOKEN`) and optionally tune API settings in
`~/.config/kiber-analyst/connectors.yaml` (see `config/connectors.example.yaml`).
Tokens are never stored in the repository or written to logs.

```bash
kiber-analyst github ingest --repo owner/repo --project sample-project --since 2026-01-01
kiber-analyst gitlab ingest --host gitlab.com --project group/project \
  --project-slug sample-project --since 2026-01-01
kiber-analyst gitverse ingest --repo owner/repo --project sample-project --since 2026-01-01

kiber-analyst external status --source github:owner/repo --project sample-project
kiber-analyst external embed  --source github:owner/repo --project sample-project
kiber-analyst search "connector design" --project sample-project --source-kind github
```

Each ingest runs discover → fetch → normalize → load with per-stage checkpoints;
`--limit` bounds a pilot run and `--dry-run` executes the full transaction and
rolls it back. A run is `partial` when pagination or an optional endpoint
(e.g. GitHub Discussions without GraphQL scope) was unavailable. Apply
`migrations/0006_external_discussions.sql` before the first external ingest.

## Roadmap

Possible future work includes cross-provider deduplication (0.2.1), additional
input adapters, operational tooling, and usability improvements. This is
exploratory only; there are no promised dates or committed scope beyond this
release.

Typical commands are available with `kiber-analyst --help`. The input path, project slug, model, and provider settings must be supplied or configured for the local environment; no production account or source is built in.

## Tests and checks

```bash
pip install -e '.[test,db,embedding,mcp]'
pytest -q
ruff check .
python -m compileall -q src
python scripts/public_release_scan.py
```

PostgreSQL integration tests are skipped unless an isolated disposable test database is explicitly configured. Never point those tests at production data.

## Architecture and security

- `src/kiber_analyst/` contains the CLI, parsers, loaders, document transfer service, search core, job worker, restricted broker, Telegram exporter, and publishers.
- `src/kiber_analyst_mcp/` exposes read-only tools and does not import write paths.
- `migrations/` defines the required database objects and reader permissions.
- `docs/` describes the data flow, schema, installation, search, and security boundaries.
- `examples/synthetic/` and `tests/` contain invented data only.
- Trusted operator-side queue integrations can set absolute job deadlines and start times; see [scheduled queue jobs](docs/job-scheduling.md).
- The project-scoped restricted broker workflow is described in [managed source control](docs/managed-control.md); Telegram export uses a separate restricted interface.

Provider keys and proxy credentials belong in local configuration files or a secret manager; never commit them. The MCP listener should bind to loopback and use a read-only database role. The broker accepts only its configured source allowlist and fixed operations; do not expose its socket to untrusted users. See [SECURITY.md](SECURITY.md) and [docs/security.md](docs/security.md).

## License

Released under the [Omsk Open License](LICENSE); the Russian text is in [LICENSE-RU.md](LICENSE-RU.md).
