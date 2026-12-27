# Feature Specification: PDF Ingest Pipeline

**Feature Branch**: [pdf-ingest-pipeline]

**Created**: 2026-10-01

**Revised**: 2026-12-11

**Status**: Approved — approved by the user (repository owner) on 2026-12-11

**Input**: User description: "Create a feature specification from specs/001_pdf_ingest_pipeline/1_requirements.md"

## Goals

Turn ft.dk PDFs into structured, versioned, citable text usable for LLM summarisation, NLP and document chat. The pipeline fetches each PDF, extracts it, and records the outcome. It does not chunk or embed text; those are downstream features. Extraction quality is the primary goal: documents are extracted one at a time (sequentially), and the achieved speed is measured to judge feasibility. There is no processing-rate limit — only the fetch rate limit (FR-002) applies.

## Clarifications

### Session 2026-10-01

- Q: What is the expected maximum number of PDF documents to be processed daily by this pipeline? → A: 5/sec on 9th gen Intel, 16GB RAM (this is a rate, not a volume; see Session 2026-11-07)
- Q: Are there any security or privacy considerations for the PDF content being processed? → A: All pdf's are publicly available and therefore not sensitive

### Session 2026-11-07

- Q: Corpus size (total and daily new)? → A: Unknown. Must be measured from the database during planning (plan.md) and recorded there.
- Q: Cache raw PDFs on disk? → A: Yes. Cached on disk, keyed by content hash, to allow re-extraction without re-downloading.
- Q: Page storage layout? → A: One row per document version holding the full Markdown (single source of truth), plus derived `page_offsets` and `page_classes` arrays. No per-page child table (pages are a layout artifact, and a second copy of the text would risk drift) and no inline page markers (they pollute LLM input).
- Q: Who selects the validation sample for SC-001? → A: A script draws a random stratified sample (by year and document type); the maintainer spot-checks the labels.
- Q: SC-010 throughput target? → A: Deferred until the extractor is chosen; must be set and measured in plan.md.

### Session 2026-11-07 (clarify review)

- Q: Should cleanup of extracted text (headers/footers, hyphenation, Unicode normalisation) happen in ingestion or in dbt? → A: In dbt. Ingestion stores the extractor's raw Markdown unmodified (constitution Principle III); a dbt model produces the cleaned text consumed by LLMs and chat.
- Q: How is an older version marked superseded when a PDF changes at the same URL? → A: Ingestion only appends version rows (raw layer is append-only). dbt derives the current version as the latest `extracted_at` per `file_id`; there is no `superseded` column.
- Q: What uniquely identifies a stored extraction row, so re-extraction with a newer extractor is allowed but re-running the same extractor is skipped? → A: `(file_id, content_hash, extractor_name, extractor_version, extractor_config_hash)`.
- Q: Which documents does the pipeline process? → A: Only PDFs whose document type is on a configured, prioritized (ordered) list of document types. Types not on the list are not fetched.
- Q: Should a higher-priority type always be fetched before a newer lower-priority one? → A: No. Newest `date_modified` first across all listed types; type rank only breaks ties.

### Session 2026-11-14

- Q: Is parallel extraction allowed, and what is the throughput goal? → A: No parallel extraction. One document at a time, quality first. The achieved documents-per-second of this sequential implementation MUST be measured to judge feasibility; the speed must never exceed 5 documents per second at any time.

### Session 2026-12-10

- Q: Are there time windows during which downloading from ft.dk is allowed? → A: Yes — promoted from plan.md into the spec as FR-026: all weekend days, plus weekdays before 08:00 and from 17:00, Europe/Copenhagen local time. Extraction runs 24/7 and is not time-gated.

### Session 2026-12-11

- Q: Is there a hard ceiling on end-to-end processing speed? → A: No. FR-025 is removed (supersedes the 2026-11-14 answer). The only rate limit is the fetch rate limit FR-002 (5 req/s, configurable, fetching only). Sequential extraction (FR-024) is unchanged, and SC-010 still requires measuring and recording the achieved documents/second to judge feasibility.

## User Scenarios & Testing

### User Story 1 - Extract PDF Documents from URLs (Priority: P1)

System operators need LLM-ready Markdown for every extractable PDF whose URL is stored in the database. The system fetches the PDF, extracts its content, and stores the result linked to the source record.

**Why this priority**: Without successful extraction no downstream processing (summarisation, analysis, chat) can occur.

**Independent Test**: Run the pipeline against a known set of PDF URLs and verify that Markdown, metadata and page offsets are stored.

**Acceptance Scenarios**:

1. **Given** a database containing PDF URLs, **When** the pipeline runs, **Then** all text-based PDFs are extracted and stored as Markdown
2. **Given** a valid text-based PDF, **When** processed, **Then** the Markdown is stored with file ID, source URL, content hash, extractor metadata, quality metrics and page offsets
3. **Given** a PDF with text pages and scanned-image pages, **When** processed, **Then** the text is stored, the document is marked `partial`, and image-only pages are listed
4. **Given** a fully scanned PDF, **When** processed, **Then** it is logged as `no_text` with a specific error type and not retried until the extractor version or OCR capability changes

---

### User Story 2 - Respect the Source (Priority: P2)

The system must respect rate limits when fetching PDFs from ft.dk.

**Why this priority**: Prevents being blocked and avoids excessive load on the source.

**Independent Test**: Configure a rate limit and verify with a mock server that it is never exceeded under load.

**Acceptance Scenarios**:

1. **Given** a configured rate limit of 5 requests per second, **When** processing multiple URLs, **Then** the pipeline never exceeds it
2. **Given** a burst of URLs, **When** the limit is reached, **Then** requests are queued and processed at the configured rate

---

### User Story 3 - Recover from Failures Idempotently (Priority: P2)

The system must recover from failures (network, database, crash) by restarting without duplicating work or losing state.

**Why this priority**: Essential for unattended production operation.

**Independent Test**: Inject faults at random points and verify a restart yields no duplicates or orphans.

**Acceptance Scenarios**:

1. **Given** a run that fails mid-process, **When** restarted, **Then** it resumes without reprocessing completed documents
2. **Given** a database connection failure, **When** the connection is restored and the pipeline restarts, **Then** state is recovered and processing continues

---

### User Story 4 - Re-extract Without Re-downloading (Priority: P3)

When the extractor improves or OCR is added, stale documents can be re-processed from the cached PDFs.

**Why this priority**: Extraction quality will improve over time; re-extraction must be cheap and must not load ft.dk.

**Independent Test**: Bump the configured extractor version, rerun with network disabled, and verify all stale documents are re-extracted.

**Acceptance Scenarios**:

1. **Given** documents extracted with an older extractor version, **When** re-extraction is run, **Then** they are re-extracted from the cache and the new version is stored

---

### Edge Cases

- Database unavailable at startup: log a clear error and exit non-zero; safe to restart
- URL returns a non-PDF file: logged as `not_a_pdf`, permanent failure, not retried
- Same URL processed twice with identical content and the same extractor: detected via the full idempotency key of FR-011 — `(file_id, content_hash, extractor_name, extractor_version, extractor_config_hash)` — and skipped as a no-op
- Same URL returns changed content: new version row appended; dbt derives the current version
- Network timeout or 5xx/429: exponential backoff with jitter, honouring `Retry-After`, up to the attempt cap
- Persistent 404/410: permanent failure, not retried
- Encrypted or corrupt PDF: permanent failure with specific error type
- Hybrid PDF (text and images): stored as `partial`, not rejected
- Text-based PDF that yields garbage (broken font encoding): flagged `suspect_encoding`

## Requirements

### Functional Requirements

#### Fetching and scheduling

- **FR-001**: System MUST fetch only PDFs whose document type is on a configured, ordered list of document types (highest priority first). Fetch order is newest `date_modified` first across all listed types; type rank only breaks ties between equal `date_modified`. New or changed documents come before retries of old failures with the same `date_modified`. Files of other types or formats MUST NOT be fetched.
- **FR-002**: System MUST limit requests to 5 per second or less (configurable). The limit applies to fetching only.
- **FR-003**: System MUST retry transient errors (timeouts, 5xx, 429) with exponential backoff and jitter, and honour `Retry-After`.
- **FR-004**: System MUST NOT automatically retry permanent errors (404/410, non-PDF, corrupt or encrypted file).
- **FR-005**: Each retriable URL MUST have a configurable maximum attempt count and cooldown. After the cap, status becomes `failed_permanent`; an operator can reset it manually.
- **FR-026**: System MUST only download from ft.dk during configured allowed time windows: all weekend days, and on weekdays before 08:00 and from 17:00 onwards, in Europe/Copenhagen local time (the timezone of the source data). The windows are configuration. Extraction is NOT time-gated and may run 24/7.

#### Extraction output

- **FR-006**: System MUST store each document's raw extractor output as Markdown preserving headings, lists and tables where possible. Ingestion MUST NOT clean or otherwise modify this text after extraction. Danish characters (æ, ø, å) MUST be preserved correctly.
- **FR-007**: A dbt model MUST produce the cleaned text from the raw Markdown: strip repeated headers, footers and page numbers, fix hyphenation and ligatures, and normalise Unicode (NFC). The cleaned text is the input for LLM, NLP and chat consumers. The cleaning MUST operate per page (split on raw `page_offsets`) and MUST recompute `page_offsets` for the cleaned text, so page citations stay correct.
- **FR-008**: System MUST preserve page boundaries via derived arrays on the document version row: `page_offsets` (character offset where each page starts in the raw Markdown) and `page_classes`. The Markdown MUST NOT contain inline page markers. A character offset MUST be mappable to a page number, in both the raw and the cleaned text.
- **FR-009**: System MUST store the document as a whole. Chunking and embedding are out of scope.

#### Provenance and versioning

- **FR-010**: Each stored document version MUST record: `file_id`, `source_url`, `date_modified`, `content_hash` (SHA-256 of the PDF bytes), `page_count`, `extractor_name`, `extractor_version`, `extractor_config_hash`, `extracted_at`, and a reference to the related domain entity via existing dbt keys.
- **FR-011**: The idempotency key MUST be `(file_id, content_hash, extractor_name, extractor_version, extractor_config_hash)`. Re-running the same extractor on the same PDF MUST be a no-op; a new extractor version or config on the same PDF MUST append a new row. Changed content at the same URL MUST append a new version row; existing rows MUST NOT be updated or overwritten, and the change MUST NOT be skipped. A dbt model derives the current row per `file_id` (latest `extracted_at`) and thereby which rows are superseded.
- **FR-012**: System MUST cache raw PDFs on disk keyed by content hash, and MUST be able to list documents whose `extractor_version` is older than the configured current version and re-extract them from the cache without network access.

#### Quality and partial content

- **FR-013**: System MUST classify each page as `text`, `low_text` or `image_only` (stored in `page_classes`), and each document as `complete`, `partial` or `no_text`.
- **FR-014**: `partial` documents MUST be stored with the extracted text and the affected page numbers, not rejected.
- **FR-015**: `no_text` documents MUST be logged with a specific error type and only retried when the extractor version or OCR capability changes, never on a plain schedule.
- **FR-016**: System MUST store per-document quality metrics: character count, characters per page, non-alphabetic ratio, detected language, approximate token count.
- **FR-017**: System MUST flag text-based documents with garbage-looking output as `suspect_encoding`. Downstream consumers MUST be able to filter on this flag.

#### Logging and observability

- **FR-018**: Each attempt MUST be logged append-only with `file_id`, `attempt_no`, `timestamp`, `status` (`success`, `partial`, `failed_transient`, `failed_permanent`, `cancelled`), `error_type`, `http_status` and duration.
- **FR-019**: The error taxonomy MUST include at least: `network_timeout`, `http_4xx`, `http_5xx`, `rate_limited`, `not_a_pdf`, `corrupt_pdf`, `encrypted_pdf`, `no_text_scanned`, `suspect_encoding`, `extractor_exception`, `db_error`.
- **FR-020**: On database unavailability at startup, the pipeline MUST log a clear error and exit non-zero, and MUST be safe to restart.
- **FR-021**: Writes MUST be atomic per document, so a crash never leaves a document version without its log entry.

#### Documentation

- **FR-022**: System MUST provide a human-readable architecture diagram.
- **FR-023**: System MUST document design decisions, rationale, upsides and downsides in a design document, covering at least the extractor choice, Markdown format, idempotency key and page-offset layout.

#### Processing model

- **FR-024**: System MUST extract one document at a time. Parallel or concurrent extraction of multiple documents MUST NOT be used in this feature; extraction quality is the primary goal, and the sequential speed is to be measured to judge feasibility. Note: there is no processing-rate ceiling (FR-025 was removed 2026-12-11); the only rate limit is the fetch rate limit FR-002, and sequential extraction already bounds end-to-end throughput at or below the fetch rate.

### Key Entities

- **Source Document**: URL, `file_id`, `date_modified` and the link to the domain entity; source of truth for what to process
- **Document Version**: one row per `(file_id, content_hash, extractor_name, extractor_version, extractor_config_hash)`; full raw Markdown, `page_offsets`, `page_classes`, quality metrics, extractor metadata. Append-only; current/superseded status is derived in dbt
- **Cleaned Document**: dbt model derived from Document Version; cleaned Markdown and recomputed `page_offsets`; the layer downstream AI consumers read
- **Processing Attempt**: append-only log of each attempt with status and error type
- **Error Type**: classification of failure modes used for filtering and retry logic (FR-019)

## Success Criteria

### Measurable Outcomes

- **SC-001**: On a script-drawn random stratified sample of at least 200 documents (stratified by year and document type, labels spot-checked by the maintainer), at least 99% of documents classified as text-based yield `complete` or `partial` output with no extractor exception.
- **SC-002**: In a test run with a mixed backlog of several document types, fetch targets are picked by `date_modified` descending across listed types, ties are broken by configured type rank, and types not on the list are never fetched.
- **SC-003**: Under load against a mock server, the measured request rate never exceeds the configured limit (at most 5 per second by default).
- **SC-004**: 100% of attempts have a log row with all required fields.
- **SC-005**: Tests show transient failures are retried up to the cap and permanent failures are not retried.
- **SC-006**: After a crash injected at a random point, a restart produces no duplicate versions and no document versions without a log entry.
- **SC-007**: On known `partial` PDFs, text pages are retained and image-only pages are listed correctly.
- **SC-008**: On a fixture, any substring offset maps to the correct page number via `page_offsets`, in both the raw Markdown and the cleaned text, verified by the project's automated transformation tests.
- **SC-009**: Bumping `extractor_version` and re-running with network disabled re-extracts every stale document from the cache.
- **SC-010**: The pipeline MUST process documents strictly sequentially (one at a time), verified by tests and by run logs showing no overlapping extractions. The achieved documents-per-second of the sequential implementation MUST be measured and recorded in plan.md on the reference hardware (specified in plan.md) to judge whether the pipeline is fast enough. There is no upper bound on measured processing speed — the only rate limit is the fetch rate limit FR-002.
- **SC-011**: The architecture diagram and design document exist and cover FR-022 and FR-023, checked by a reviewer against a short checklist.
- **SC-012**: With the clock outside an allowed window, the pipeline makes no download requests; inside a window, downloads resume at up to the configured rate (verified against a mock server with an advanced clock — quickstart Scenarios 8–9). Extraction continues regardless of the window.

## Assumptions

- PDF documents are predominantly text-based; OCR is out of scope now but the design MUST NOT prevent adding it later (FR-014, FR-015)
- All PDF URLs are sourced from the ft.dk domain
- All PDFs are publicly available and contain no sensitive data
- URLs to process are stored in the database with metadata including file ID, date modified and document type
- 178,034 PDFs (41% of all PDFs) have a `dokumentid` with no matching `raw.document` row and thus no document type; they never match the type allowlist and are NOT fetched (measured read-only 2026-12-10)
- The database contains 28 document types. Excluded: Spørgsmål, Svar, Forespørgsel, § 20-spørgsmål, Referat, Rådsmødedokument, Stedfortræderbrev, Formandsmeddelelse, Dagsorden, Tekstdel, Orlovsansøgning, Ugeplan, Andet. Included and prioritized: 1. Forslagstekst, 2. Kommissionsforslag, 3. Aktstykke, 4. Fremsættelsestale, 5. Redegørelse, 6. Ministerredegørelse, 7. Beretning, 8. Statsrevisorbemærkning, 9. Indstilling til EB, 10. Godkendelsesindstilling, 11. Bilag, 12. Grundnotat, 13. Notat, 14. Info-note, 15. EU-note. The prioritized list of document types is configuration; its contents are decided in plan.md after inspecting the database
- The database (DuckDB) is available during pipeline execution; no ORM layer is needed
- Network connectivity to ft.dk is generally reliable with occasional transient failures
- A rate limit of 5 requests per second is acceptable for ft.dk
- Corpus size is unknown and will be measured during planning
- Sufficient disk storage exists for the raw PDF cache and the extracted Markdown
- Pipeline runs on a single machine with 9th generation Intel CPU and 16GB RAM
- Extraction is sequential (one document at a time); the primary goal is extraction quality. No processing-rate ceiling applies (FR-025 removed 2026-12-11); only the fetch rate is limited (FR-002)
- Chunking, embeddings and LLM calls are separate downstream features that read from the Cleaned Document model

## Out of Scope

- OCR, chunking, embedding, summarisation and the chat interface
- Sources other than ft.dk
- PDFs whose `dokumentid` has no matching `raw.document` row (178,034 files, 41% of all PDFs, measured 2026-12-10): they have no document type, never match the allowlist, and are never fetched. Revisit only if the raw load is fixed.
