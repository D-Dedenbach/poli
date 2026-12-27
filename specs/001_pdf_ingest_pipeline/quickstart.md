# Quickstart / Validation Guide: PDF Ingest Pipeline (Phase 1)

Runnable validation scenarios for the finished feature. Implementation details live in `tasks.md`; entities in [data-model.md](data-model.md); decisions in [plan.md](plan.md) and [research.md](research.md).

## Prerequisites

- `.venv` set up: `uv sync` (all commands via `uv run`, per AGENTS.md)
- `data/data.duckdb` present and never deleted
- Config in `document_extraction/config.py`: rate limit 5 req/s, retry cap/cooldown, document-type allowlist, extractor version, **time windows for download**

## Running the pipeline

Start the long-lived process (both workers):

```bash
uv run python -m document_extraction.pipeline
```

**Verbose mode** — logs every worker step (fetch start, cache write, window open/close, extract start/done, store, skips, retries) at INFO level:

```bash
uv run python -m document_extraction.pipeline --verbose
# or: PDF_PIPELINE_VERBOSE=1 uv run python -m document_extraction.pipeline
```

- **Download worker**: fetches ft.dk PDFs at ≤ 5 req/s, only during allowed windows (FR-026: weekends, weekdays < 08:00 and ≥ 17:00 Europe/Copenhagen). Outside windows it sleeps; extraction continues.
- **Extraction worker**: processes cached PDFs 24/7, strictly one document at a time (FR-024), writing append-only rows to `pdf.document_version` / `pdf.processing_attempt`.
- **Stop**: SIGTERM/SIGINT — the download worker finishes its current fetch, the extraction worker finishes the current document.
- **Startup failure**: if the database is unavailable, the process logs an error and exits non-zero (FR-020); safe to restart.
- **Logs**: each attempt is recorded in `pdf.processing_attempt` with status, error_type, http_status, duration.

Re-extract everything with a newer extractor (no network needed, uses the cache):

1. Bump `EXTRACTOR_VERSION` in `document_extraction/config.py`.
2. Restart the pipeline; stale versions are re-extracted from `data/pdf_cache/` (FR-012, SC-009).

Inspect progress:

```sql
-- attempts by status
SELECT status, count(*) FROM pdf.processing_attempt GROUP BY 1;
-- extracted documents by status
SELECT status, count(*) FROM pdf.document_version GROUP BY 1;
```

## Scenario 1 — extract a known small PDF end-to-end

1. Pick one known `Forslagstekst` PDF URL (rank-1 included type; `Spørgsmål` is on the excluded list and would never be fetched) from the DB:
   `uv run python -c "import duckdb; print(duckdb.connect('data/data.duckdb', read_only=True).execute(\"select filurl from raw.file f join raw.document d on d.id=f.dokumentid join raw.document_type t on t.id=d.typeid where lower(f.format)='pdf' and t.type='Forslagstekst' limit 1\").fetchall())"`
2. Run the pipeline in dry-run/limit mode on that one file.
3. **Expected**: one `pdf.document_version` row with `status='complete'`, `page_count >= 1`, `page_offsets[1] > 0`, valid `content_hash`, one `success` row in `pdf.processing_attempt`, and the raw PDF cached at `data/pdf_cache/<content_hash>.pdf`.

## Scenario 2 — idempotency

1. Re-run the pipeline on the same file.
2. **Expected**: no new rows; the attempt is skipped/logged as duplicate-skip; exit clean. (FR-010/FR-011, SC-006)

## Scenario 3 — rate limit and ordering

1. Run against a mock HTTP server serving fake PDFs (test fixture), with a backlog spanning several document types and dates.
2. **Expected**: request timestamps never exceed 5/s (SC-003); fetch order is `opdateringsdato` desc across allowlisted types, type rank breaks ties (SC-002); non-allowlisted types are never fetched (FR-001).

## Scenario 4 — failure handling

1. Mock: 500 with `Retry-After`, then 404; an encrypted PDF; a scanned (image-only) PDF.
2. **Expected**: transient retried with backoff up to the cap then `failed_permanent`; 404/encrypted permanent from the start; scanned → `no_text_scanned`, stored as `no_text`, not retried on schedule (FR-004/FR-005/FR-015, SC-005/SC-006).

## Scenario 5 — partial and quality flags

1. Use a hybrid PDF (text pages + image pages) and a PDF with broken font encoding.
2. **Expected**: hybrid stored as `partial` with image-only pages listed in `page_classes` (FR-014, SC-007); garbage text flagged `suspect_encoding=true` (FR-017).

## Scenario 6 — dbt cleaning and page citations

1. `cd dbt && uv run dbt run` then `uv run dbt test`.
2. **Expected**: `app_pdf_text_cleaned` contains cleaned Markdown with recomputed `page_offsets`; a dbt test maps sample substring offsets to correct page numbers in both raw and cleaned text (FR-007/FR-008, SC-008); current version per `file_id` = latest `extracted_at`.

## Scenario 7 — re-extraction from cache without network

1. Bump `extractor_version` in config; rerun with network disabled.
2. **Expected**: all stale documents re-extracted from `data/pdf_cache/`, new version rows appended, old rows untouched (FR-011/FR-012, SC-009).

## Scenario 8 — streaming: download during window, extract 24/7

1. Start pipeline with current time **outside** a download window (e.g., weekday 09:00).
2. Verify: download worker is idle; extraction worker processes cached PDFs (if any).
3. Advance system clock (or wait) to a download window (e.g., weekday 18:00).
4. Verify: download worker resumes fetching at ≤ 5 req/s; extraction continues in parallel.
5. **Expected**: cache grows during window, shrinks outside it; extraction never stops; no overlapping extractions (FR-024).

## Scenario 9 — time-gating: pause/resume download

1. Start pipeline during a download window with an empty cache.
2. After a few minutes, advance clock to outside window.
3. **Expected**: download worker pauses after finishing current fetch; extraction worker continues; no new network calls until next window.
4. Advance clock back into a window.
5. **Expected**: download worker resumes immediately; extraction continues uninterrupted.

## Scenario 10 — sequential processing and measured throughput

1. Run the pipeline on ~20 mixed documents during a download window; inspect attempt logs.
2. **Expected**: no overlapping extraction intervals (FR-024); measured docs/s recorded per SC-010. There is no processing-rate limit — only the FR-002 fetch cap of 5 req/s applies. Reference measurements in research.md: ~0.8 docs/s small docs, ~0.02 docs/s for a 124-page doc.

## Test suites (constitution Principle IV)

- `uv run pytest tests/pipeline` — ingestion tests (new: `tests/document_extraction_tests/`)
- `cd dbt && uv run dbt test` — cleaning/citation tests
- `uv run pytest tests/api` — must still pass (no API changes expected)
