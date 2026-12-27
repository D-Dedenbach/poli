---

description: "Task list for feature 001_pdf_ingest_pipeline (PDF ingest pipeline)"
---

# Tasks: PDF Ingest Pipeline

**Input**: Design documents from `/specs/001_pdf_ingest_pipeline/`

**Prerequisites**: plan.md (required), spec.md (required for user stories, approved 2026-12-11), research.md, data-model.md, quickstart.md

**Test plan approved**: 2026-12-11

**Tests**: Every task lists its planned tests as a `Tests:` sub-bullet (path::name - what it validates, or `N/A - reason`). Tests are written first and must fail before implementation; a task is done only when all of its tests pass (constitution Principle IV).

**Organization**: Tasks are grouped by user story to enable independent implementation and testing of each story.

## Format: `[ID] [P?] [Story] Description`

- **[P]**: Can run in parallel (different files, no dependencies)
- **[Story]**: Which user story this task belongs to (e.g., US1, US2, US3, US4)
- Include exact file paths in descriptions

---

## Phase 1: Setup (Shared Infrastructure)

- [X] T001 Amend constitution (MINOR 1.3.0 → 1.4.0): add `pymupdf4llm` to the tech stack in `.specify/memory/constitution.md`, with the AGPL internal-use note from research.md
  - Tests: N/A — governance document; verified by maintainer review
- [X] T002 Add `pymupdf4llm` dependency via `uv add pymupdf4llm` (updates `pyproject.toml` + `uv.lock`)
  - Tests: N/A — dependency pin; smoke check `uv run python -c "import pymupdf4llm"`
- [X] T003 Create `document_extraction/config.py`: rate limit (5 req/s), retry cap/cooldown, 15-type prioritized allowlist (FR-001), extractor name/version/config, download time windows (FR-026)
  - Tests: N/A — configuration
- [X] T004 [P] Create `document_extraction/time_utils.py`: `is_allowed_download_window(dt)` — all weekend days, weekdays before 08:00 and from 17:00, Europe/Copenhagen local time (FR-026)
  - Tests: `tests/document_extraction_tests/test_time_utils.py::test_weekend_allowed` — Saturday and Sunday return True
  - Tests: `tests/document_extraction_tests/test_time_utils.py::test_weekday_morning_allowed` — weekday 07:59 returns True
  - Tests: `tests/document_extraction_tests/test_time_utils.py::test_weekday_midday_blocked` — weekday 09:00–16:59 return False
  - Tests: `tests/document_extraction_tests/test_time_utils.py::test_weekday_evening_allowed` — weekday 17:00 returns True
  - Tests: `tests/document_extraction_tests/test_time_utils.py::test_timezone_copenhagen` — windows are evaluated in Europe/Copenhagen, not UTC

---

## Phase 2: Foundational (Blocking Prerequisites)

**⚠️ CRITICAL**: No user story work can begin until this phase is complete

- [X] T005 Create append-only `pdf` schema and tables `pdf.document_version` + `pdf.processing_attempt` in `data/data.duckdb` per `data-model.md`, with unique key `(file_id, content_hash, extractor_name, extractor_version, extractor_config_hash)` (FR-011). Never delete or overwrite the database (constitution Database Rules)
  - Tests: `tests/document_extraction_tests/test_storage.py::test_schema_created` — tables exist with all columns from data-model.md
  - Tests: `tests/document_extraction_tests/test_storage.py::test_unique_idempotency_key_enforced` — inserting a duplicate 5-part key is rejected
- [X] T006 [P] Implement `document_extraction/pdf_cache.py`: write/read raw PDFs at `data/pdf_cache/<sha256>.pdf` (FR-012), written once per content hash
  - Tests: `tests/document_extraction_tests/test_pdf_cache.py::test_write_read_roundtrip` — cached bytes identical to source
  - Tests: `tests/document_extraction_tests/test_pdf_cache.py::test_idempotent_write` — second write of same hash is a no-op
- [X] T007 [P] Implement `document_extraction/storage.py`: atomic append of document version + attempt log in one transaction via `utils/db_connection.py` (FR-021)
  - Tests: `tests/document_extraction_tests/test_storage.py::test_atomic_write_version_and_attempt` — both rows committed together
  - Tests: `tests/document_extraction_tests/test_storage.py::test_no_orphan_version_without_log` — crash between writes leaves neither row

**Checkpoint**: Foundation ready — user story implementation can now begin

---

## Phase 3: User Story 1 — Extract PDF Documents from URLs (Priority: P1) 🎯 MVP

**Goal**: Fetch allowlisted ft.dk PDFs, extract per-page Markdown with pymupdf4llm, store append-only versions + attempts, cache raw PDFs.

**Independent Test**: Run the pipeline against a known set of PDF URLs and verify Markdown, metadata and page offsets are stored (quickstart Scenario 1).

- [X] T008 [P] [US1] Implement `document_extraction/extractor.py`: pymupdf4llm `page_chunks=True` per-page extraction, `page_offsets`, `page_classes` (`text`/`low_text`/`image_only`), quality metrics (char count, chars/page, non-alpha ratio, language, approx token count), `suspect_encoding` flag (FR-006/008/013/016/017)
  - Tests: `tests/document_extraction_tests/test_extractor.py::test_page_offsets_exact` — offsets map every chunk start to the right page (SC-008 raw side)
  - Tests: `tests/document_extraction_tests/test_extractor.py::test_page_classes` — image-only page classified `image_only`
  - Tests: `tests/document_extraction_tests/test_extractor.py::test_quality_metrics` — all FR-016 metrics present
  - Tests: `tests/document_extraction_tests/test_extractor.py::test_suspect_encoding_flag` — garbage text flagged (FR-017)
- [X] T009 [P] [US1] Implement `document_extraction/download_worker.py`: time-gated fetch (FR-026), SHA-256, write to cache, skip non-PDF
  - Tests: `tests/document_extraction_tests/test_download_worker.py::test_fetch_caches_pdf` — PDF cached at `data/pdf_cache/<hash>.pdf`
  - Tests: `tests/document_extraction_tests/test_download_worker.py::test_skips_outside_window` — no requests when window closed (SC-012)
- [X] T010 [US1] Implement `document_extraction/extraction_worker.py`: sequential loop cache → extract → store, strictly one document at a time (FR-024)
  - Tests: `tests/document_extraction_tests/test_extraction_worker.py::test_sequential_no_overlap` — log timestamps show no overlapping extractions (SC-010)
  - Tests: `tests/document_extraction_tests/test_extraction_worker.py::test_stores_version_row` — FR-010 fields all populated
- [X] T011 [US1] Implement `document_extraction/pipeline.py` orchestrator: start both workers, graceful SIGTERM/SIGINT shutdown, exit non-zero if DB unavailable at startup (FR-020)
  - Tests: `tests/document_extraction_tests/test_pipeline.py::test_db_unavailable_exits_nonzero` — clear error logged, non-zero exit
- [X] T012 [US1] Implement queue query in `document_extraction/pipeline.py`: allowlisted types only, `opdateringsdato` desc, type-rank tie-break, `lower(format)='pdf'`, files without a matching `raw.document` row never fetched (FR-001)
  - Tests: `tests/document_extraction_tests/test_queue.py::test_order_and_allowlist` — SC-002 ordering verified
  - Tests: `tests/document_extraction_tests/test_queue.py::test_untyped_files_never_fetched` — 178,034 untyped files excluded
- [X] T013 [US1] Add dbt models `dbt/models/staging/documents/stg_pdf_document_version.sql`, `stg_pdf_processing_attempt.sql` + extend `_documents__sources.yml` with `pdf` schema sources and tests
  - Tests: `cd dbt && uv run dbt test` — source tests (unique/not_null) on new sources pass
- [X] T014 [US1] Implement `dbt/models/app/app_pdf_text_cleaned.sql`: per-page cleaning on raw `page_offsets` (strip headers/footers/page numbers, hyphenation, ligatures, NFC), recompute `page_offsets`, select current version per `file_id` (latest `extracted_at`) (FR-007, FR-011)
  - Tests: `cd dbt && uv run dbt test` — `test_cleaned_offsets_map_to_pages` verifies any substring offset maps to correct page in cleaned text (SC-008)
  - Tests: `cd dbt && uv run dbt test` — `test_current_version_latest_extracted_at` verifies superseded derivation (FR-011)

**Checkpoint**: User Story 1 fully functional and independently testable

---

## Phase 4: User Story 2 — Respect the Source (Priority: P2)

**Goal**: Rate limiting (FR-002) and download time windows (FR-026) are enforced.

**Independent Test**: Mock server under load never sees more than the configured req/s; clock-advanced run makes no requests outside windows (quickstart Scenarios 3, 8, 9).

- [X] T015 [US2] Wire pre-existing `document_extraction/rate_handling.py` sliding-window limiter into `download_worker.py` (≤5 req/s, configurable)
  - Tests: `tests/document_extraction_tests/test_rate_limit.py::test_never_exceeds_limit_under_load` — burst of URLs against mock server never exceeds 5 req/s (SC-003, FR-002)
- [X] T016 [US2] Implement pause/resume of downloads across window boundaries in `download_worker.py` (uses `time_utils.py`)
  - Tests: `tests/document_extraction_tests/test_download_worker.py::test_no_requests_outside_window` — with clock outside window, zero requests hit mock server (SC-012)
  - Tests: `tests/document_extraction_tests/test_download_worker.py::test_resume_inside_window` — downloads resume at up to configured rate inside window; extraction continues regardless

**Checkpoint**: US1 + US2 work independently

---

## Phase 5: User Story 3 — Recover from Failures Idempotently (Priority: P2)

**Goal**: Transient vs permanent failure handling, retry cap, idempotent restart, atomic writes.

**Independent Test**: Fault injection at random points; restart yields no duplicates or orphans (quickstart Scenarios 2, 4).

- [X] T017 [US3] Implement retry logic in `download_worker.py`: exponential backoff + jitter for transient errors (timeout/5xx/429) honouring `Retry-After`; permanent errors (404/410, non-PDF, corrupt, encrypted) never retried; attempt cap → `failed_permanent` with operator reset via appended log row (FR-003/004/005)
  - Tests: `tests/document_extraction_tests/test_retry.py::test_transient_retried_with_backoff` — mock 500+Retry-After is retried with growing delays
  - Tests: `tests/document_extraction_tests/test_retry.py::test_permanent_not_retried` — 404/encrypted produce no second request (SC-005)
  - Tests: `tests/document_extraction_tests/test_retry.py::test_cap_reached` — after configured cap, status becomes `failed_permanent`
- [X] T018 [US3] Implement append-only attempt logging with full FR-019 error taxonomy in `storage.py`
  - Tests: `tests/document_extraction_tests/test_logging.py::test_all_attempts_logged_with_fields` — 100% of attempts have file_id, attempt_no, ts, status, error_type, http_status, duration (SC-004, FR-018/019)
- [X] T019 [US3] Implement idempotency and crash recovery in `pipeline.py`/`storage.py`: skip existing 5-part key, resume without reprocessing on restart (FR-010/011)
  - Tests: `tests/document_extraction_tests/test_pipeline.py::test_restart_no_duplicates` — crash injected mid-run, restart produces no duplicate versions (SC-006)
  - Tests: `tests/document_extraction_tests/test_pipeline.py::test_idempotent_rerun_noop` — same extractor + same PDF is a no-op
- [X] T020 [US3] Implement partial/no_text document handling in `extractor.py`/`extraction_worker.py` (FR-013/014/015)
  - Tests: `tests/document_extraction_tests/test_extractor.py::test_partial_stores_text_pages` — hybrid PDF stored as `partial` with image-only pages listed (SC-007)
  - Tests: `tests/document_extraction_tests/test_extractor.py::test_no_text_not_retried_on_schedule` — `no_text_scanned` documents only retried on extractor version change (FR-015)

**Checkpoint**: US1–US3 work independently

---

## Phase 6: User Story 4 — Re-extract Without Re-downloading (Priority: P3)

**Goal**: Stale extractor versions re-extracted from cache with no network access.

**Independent Test**: Bump extractor version, rerun with network disabled, all stale documents re-extracted (quickstart Scenario 7).

- [X] T021 [US4] Implement stale-version listing + re-extraction path in `pipeline.py`/`extraction_worker.py` (FR-012)
  - Tests: `tests/document_extraction_tests/test_reextract.py::test_reextracts_stale_without_network` — network disabled, all documents with old `extractor_version` re-extracted from `data/pdf_cache/` (SC-009)
  - Tests: `tests/document_extraction_tests/test_reextract.py::test_appends_new_version` — new row appended, old row untouched (FR-011)

**Checkpoint**: All user stories independently functional

---

## Phase 7: Polish & Cross-Cutting Concerns

- [X] T022 [P] Update `ARCHITECTURE.md` in the same change as the code: add the PDF ingest pipeline (constitution Principle V)
  - Tests: N/A — documentation; verified against reviewer checklist (SC-011, FR-022/023)
- [X] T023 [P] Create SC-001 validation sample script (random stratified ≥200 docs by year × type, seed fixed; maintainer spot-checks labels)
  - Tests: `tests/document_extraction_tests/test_sample.py::test_stratified_sample_size` — sample ≥200 and stratified by year and type (SC-001)
- [X] T024 Sync `specs/001_pdf_ingest_pipeline/plan.md` to the approved spec (2026-12-11): remove stale FR-025 references, add FR-026 time windows, mark spec Approved, replace the ~0.34 docs/s placeholder with the measured figure after the first full run (SC-010)
  - Tests: N/A — documentation; verified by diff against spec.md
- [X] T025 Run full validation: `uv run pytest tests/pipeline`, `cd dbt && uv run dbt test`, `uv run pytest tests/api` — all three suites must pass before the feature is complete (constitution Principle IV); plus quickstart.md scenarios 1–10
  - Tests: the three test suites themselves

---

## Dependencies & Execution Order

- **Setup (Phase 1)**: no dependencies — start immediately
- **Foundational (Phase 2)**: depends on Setup — blocks all user stories
- **User stories**: depend on Foundational; proceed in priority order US1 → US2 → US3 → US4 (single developer) or in parallel after Phase 2
- **Polish (Phase 7)**: depends on all user stories

### Parallel opportunities
- T004, T006, T007 are marked [P]
- T008, T009 within US1 are marked [P]
- T022, T023 in Polish are marked [P]

## Implementation Strategy

1. Complete Phase 1 (Setup) + Phase 2 (Foundational)
2. Complete Phase 3 (US1) — this is the **MVP**: stop and validate independently
3. Add US2, US3, US4 incrementally, each independently testable
4. Finish with Phase 7 (Polish), all three test suites green

## Notes

- [P] = different files, no dependencies on incomplete tasks
- [USx] labels map tasks to spec user stories
- Tests are written first and must fail before implementation (Principle IV)
- Never delete or overwrite `data/data.duckdb`
- All Python run via `uv run`
