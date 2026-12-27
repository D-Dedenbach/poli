# Data Model: PDF Ingest Pipeline (Phase 1)

All pipeline-written tables live in a new append-only schema **`pdf`** in `data/data.duckdb`. Nothing in `raw` or `raw_staging` is ever modified. dbt derives everything else.

## Source tables and column mapping (verified read-only, 2026-11-14)

| Source (schema.table.column) | Used as |
|---|---|
| `raw.file.id` | `file_id` |
| `raw.file.dokumentid` | `document_id` (join key to `raw.document.id`) |
| `raw.file.filurl` | `source_url` |
| `raw.file.opdateringsdato` | `date_modified` (fetch ordering) |
| `raw.file.format` | selection filter: `lower(format) = 'pdf'` (casing is inconsistent: `PDF`/`pdf`) |
| `raw.file.titel`, `raw.file.versionsdato`, `raw.file.variantkode` | metadata only |
| `raw.document.id`, `raw.document.typeid` | join `document_id -> typeid` |
| `raw.document_type.id.type` | document type label; allowlist + tie-break rank from `document_extraction/config.py` |

Existing dbt staging views already expose these as `stg_file`, `stg_document`, `stg_document_type` (views over `raw`); the pipeline reads `raw.*` directly (no ORM, per spec assumptions) and dbt models read `pdf.*`.

## Entities

### pdf.document_version (append-only; one row per idempotency key)

Idempotency/unique key: `(file_id, content_hash, extractor_name, extractor_version, extractor_config_hash)`.

| Column | Type | Notes |
|---|---|---|
| file_id | BIGINT | from `raw.file.id` |
| document_id | BIGINT | from `raw.file.dokumentid`; domain link (case/proposal/vote via existing dbt keys) |
| source_url | VARCHAR | `filurl` |
| date_modified | TIMESTAMPTZ | `opdateringsdato` |
| content_hash | VARCHAR(64) | SHA-256 of the PDF bytes |
| page_count | INTEGER | |
| extractor_name | VARCHAR | e.g. `pymupdf4llm` |
| extractor_version | VARCHAR | library version |
| extractor_config_hash | VARCHAR(64) | hash of extraction config |
| extracted_at | TIMESTAMPTZ | |
| raw_markdown | VARCHAR | full raw extractor output, unmodified |
| page_offsets | BIGINT[] | char offset in `raw_markdown` where each page starts |
| page_classes | VARCHAR[] | per page: `text` / `low_text` / `image_only` |
| status | VARCHAR | `complete` / `partial` / `no_text` |
| char_count | INTEGER | |
| chars_per_page | DOUBLE | |
| non_alpha_ratio | DOUBLE | |
| language | VARCHAR | detected language |
| approx_token_count | INTEGER | |
| suspect_encoding | BOOLEAN | FR-017 flag |

### pdf.processing_attempt (append-only log)

| Column | Type | Notes |
|---|---|---|
| id | BIGINT (identity) | |
| file_id | BIGINT | |
| attempt_no | INTEGER | |
| ts | TIMESTAMPTZ | |
| status | VARCHAR | `success` / `partial` / `failed_transient` / `failed_permanent` / `cancelled` |
| error_type | VARCHAR | taxonomy per FR-019: `network_timeout`, `http_4xx`, `http_5xx`, `rate_limited`, `not_a_pdf`, `corrupt_pdf`, `encrypted_pdf`, `no_text_scanned`, `suspect_encoding`, `extractor_exception`, `db_error` |
| http_status | INTEGER NULL | |
| duration_ms | INTEGER | |

### Disk cache

`data/pdf_cache/<content_hash>.pdf` — the unmodified PDF bytes (constitution Principle III: raw data is never modified). Written once per content hash; enables re-extraction without network (FR-012/SC-009).

### dbt models (derived; nothing here is written by the pipeline)

- `stg_pdf_document_version` — view over `pdf.document_version` with typed casts.
- `stg_pdf_processing_attempt` — view over `pdf.processing_attempt`.
- `app_pdf_text_cleaned` — the cleaned document: splits `raw_markdown` on `page_offsets` per page, strips repeated headers/footers/page numbers, fixes hyphenation/ligatures, normalises Unicode (NFC), recomputes `page_offsets` for the cleaned text (FR-007), and selects the current version per `file_id` (latest `extracted_at`, per clarified FR-011). This is the table downstream LLM/NLP/chat features read.

## State transitions

Attempts: `failed_transient` → retried with backoff up to the configured cap → `failed_permanent`; `failed_permanent` → only via an appended `reset` log row by an operator. Documents: `no_text` rows are only re-extracted when `extractor_version`/config changes (FR-015). Versions: new `(file_id, content_hash, extractor…)` combination appends a row; older rows are never updated — "superseded" is derived in dbt.

## Validation rules (from spec)

- FR-021: a document version row and its attempt row are written in one transaction (atomic per document).
- FR-008/SC-008: every offset in `page_offsets` maps to a page; cleaned text keeps the same invariant.
- FR-017: `suspect_encoding = true` when `non_alpha_ratio` exceeds the configured threshold or language detection fails.
