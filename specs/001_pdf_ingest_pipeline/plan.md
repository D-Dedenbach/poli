# Implementation Plan: PDF Ingest Pipeline

**Branch**: `001_pdf_ingest_pipeline` | **Date**: 2026-11-14 | **Spec**: [spec.md](spec.md)

**Input**: Feature specification from `/specs/001_pdf_ingest_pipeline/spec.md`

## Summary

Build a **streaming PDF ingest pipeline** that separates time-gated downloading from continuous extraction. A download worker fetches ft.dk PDFs listed in `raw.file` (only 15 prioritized document types; 15 excluded) at up to 5 req/s **only during allowed windows** (weekends, and weekdays before 08:00 and after 17:00). An extraction worker processes cached PDFs **24/7**, strictly one document at a time, using `pymupdf4llm` (AGPL, new dependency → constitution amendment MINOR 1.3.0→1.4.0). Raw PDFs are cached on disk by content hash. Cleaning (headers/footers, hyphenation, Unicode) happens in dbt, per the constitution; downstream LLM/NLP/chat consumers read the cleaned dbt model. Fetch rate is capped at 5 req/s (FR-002) — the only rate limit; there is no processing-rate limit (FR-025 removed 2026-12-11). Extraction planning estimate ~0.34 docs/s (unweighted placeholder, corpus-weighted value to be measured per SC-010). Measured throughput (research.md): ~0.8 docs/s for small docs (network-bound), ~0.02 docs/s for a 124-page doc (CPU-bound).

## Technical Context

**Language/Version**: Python 3.12 (managed with uv, per constitution)

**Primary Dependencies**: `pymupdf4llm` (AGPL licence; brings `pymupdf`) for Markdown extraction, `requests`, `duckdb`, `dlt[duckdb]`, `dbt-duckdb`, `pydantic` (per constitution tech stack). `pymupdf4llm` is a **new dependency**, so a constitution amendment (MINOR: 1.3.0 → 1.4.0) is required and noted below.

**Storage**: DuckDB at `data/data.duckdb` (never deleted/overwritten). New append-only schema `pdf` (extraction versions + attempt log). Raw PDF cache on disk at `data/pdf_cache/<sha256>.pdf`. dbt reads `raw.*` and `pdf.*`. **Retention**: Cached raw PDFs in `data/pdf_cache/` are retained **indefinitely** to support re-extraction with future extractor versions (FR-012) and to satisfy the constitution's reproducibility principle. Disk usage is bounded (~20–25 GB for the full corpus) and the files are public, so no automated cleanup is required.

**Testing**: `uv run pytest tests/pipeline` (ingestion tests; new tests go in `tests/document_extraction_tests/`), `uv run dbt test` from `dbt/` for the cleaning models. Test-first per constitution Principle IV.

**Target Platform**: Single Linux machine, 9th-gen Intel, 16GB RAM. Pipeline runs as a long-lived process with two worker threads (download + extraction).

**Project Type**: Internal ETL pipeline (CLI entry point `document_extraction/pipeline.py`); no external user-facing interface, so no `contracts/` artifacts.

**Performance Goals**: Never exceed 5 requests/second to ft.dk (FR-002) — the only rate limit. No end-to-end processing-rate limit (FR-025 removed 2026-12-11); sequential extraction per FR-024 already bounds throughput at or below the fetch rate. Extraction is sequential (FR-024). Achieved throughput is measured and recorded, not targeted: download ~5 req/s during windows, extraction planning estimate ~0.34 docs/s 24/7 (unweighted placeholder; measured anchors: ~0.8 docs/s for 1-page docs, ~0.02 docs/s for a 124-page doc — see research.md).

**Constraints**: Sequential extraction (no parallel extraction, FR-024); raw layer append-only and unmodified; cleaning only in dbt; database never deleted; fetch rate limit 5 req/s configurable (FR-002); **download only allowed in time windows** (FR-026: weekends, weekdays < 08:00 and ≥ 17:00, Europe/Copenhagen); extraction runs 24/7.

**Scale/Scope**: Measured from the database (read-only inspection, 2026-11-14): **81,816 PDF files** to process (verified by read-only query 2026-12-10; 15 included types out of 28 total; see spec Assumptions for full list). `opdateringsdato` range: 2020-02-13 to 2026-06-09. Excluded types (13): Spørgsmål, Svar, Forespørgsel, § 20-spørgsmål, Referat, Rådsmødedokument, Stedfortræderbrev, Formandsmeddelelse, Dagsorden, Tekstdel, Orlovsansøgning, Ugeplan, Andet. Additionally, 178,034 PDFs have no joinable document type and are never fetched (see research.md). Included and prioritized types (15): 1. Forslagstekst, 2. Kommissionsforslag, 3. Aktstykke, 4. Fremsættelsestale, 5. Redegørelse, 6. Ministerredegørelse, 7. Beretning, 8. Statsrevisorbemærkning, 9. Indstilling til EB, 10. Godkendelsesindstilling, 11. Bilag, 12. Grundnotat, 13. Notat, 14. Info-note, 15. EU-note. Fetch order is `opdateringsdato` desc across these 15 types, type rank breaks ties (spec FR-001). **Estimates**: ~20–25 GB cache space; download 4.5 hours at 5 req/s; extraction 67 hours at ~0.34 docs/s.

## Constitution Check

*GATE: passes except one new dependency.*

- **Constitution amendment required**: `pymupdf4llm` is a new dependency (AGPL licence) and is not in the current tech stack (constitution Section Technology Stack). This requires a MINOR amendment (1.3.0 → 1.4.0). The change is justified because `pymupdf4llm` is the only tested extractor that meets FR-006 (structure preservation: headings, tables, reflowed text). `markitdown` (already installed) fails FR-006; `docling` (also not installed) is a close second but slower and performs OCR by default (out of scope). **AGPL note (decided 2026-12-10)**: internal-only pipeline; the library is neither distributed nor offered as a network service, so AGPL obligations are not triggered (details in research.md).

*Re-check after Phase 1 design below.*

- **I Data-Centric (reproducible/idempotent/traceable)**: dependencies locked via uv; idempotency key `(file_id, content_hash, extractor_name, extractor_version, extractor_config_hash)`; every extraction row carries `file_id`, `source_url`, `content_hash`, page offsets → traceable to PDF and page.
- **II Incremental**: pipeline skips `(file_id, content_hash, extractor...)` keys already present; changed content appends a new version row.
- **III Transformation separation**: raw PDFs cached unmodified on disk; extraction output stored unmodified in the append-only `pdf` schema; all cleaning (headers/footers, hyphenation, NFC) lives in a dbt model that recomputes page offsets.
- **IV Test-first**: enforced in tasks.md (not written here); test suites are `uv run pytest tests/pipeline` and `uv run dbt test`.
- **V Documentation first**: this plan.md contains the required mermaid diagram (below, pre-existing vs new distinguished) for explicit user acceptance; `ARCHITECTURE.md` is updated in the same change as the code; dbt models get `schema.yml` docs.
- **Database rules**: DB inspected read-only before planning (done, results above); source tables and column mappings documented in data-model.md; `data/data.duckdb` never deleted.
- **Tech stack**: one new dependency (`pymupdf4llm`, AGPL) → the MINOR constitution amendment 1.3.0 → 1.4.0 noted above IS required; no other stack changes.

## Project Structure

### Documentation (this feature)

```text
specs/001_pdf_ingest_pipeline/
├── plan.md              # This file
├── spec.md              # Feature spec (Status: Approved 2026-12-11 — see spec.md header)
├── research.md          # Phase 0 output: extractor choice, benchmark, corpus measurement
├── data-model.md        # Phase 1 output: entities, fields, source column mappings
├── quickstart.md        # Phase 1 output: runnable validation guide
└── tasks.md             # Phase 2 output (/speckit.tasks - NOT created here)
```

(`contracts/` is intentionally absent: this is a purely internal pipeline with no external interface.)

### Source Code (repository root)

```text
document_extraction/                 # pre-existing skeleton, reworked by this feature
├── __init__.py
├── config.py            # NEW: rate limit, retry caps, document-type allowlist, extractor version/config, time windows
├── rate_handling.py     # pre-existing sliding-window rate limiter (reused)
├── time_utils.py        # NEW: is_allowed_download_window() helper
├── pdf_cache.py         # NEW: data/pdf_cache/<sha256>.pdf read/write
├── extractor.py         # NEW: per-page extraction via pymupdf4llm, page classes, offsets, quality metrics
├── download_worker.py  # NEW: time-gated fetcher, writes to cache
├── extraction_worker.py# NEW: 24/7 processor, reads from cache, one at a time
├── pipeline.py          # NEW: orchestrator; starts both workers, handles graceful shutdown
├── extraction_handler.py# pre-existing skeleton, replaced by download_worker.py + extraction_worker.py
└── storage.py           # NEW: append-only writes to pdf schema via utils/db_connection.py
utils/db_connection.py               # pre-existing singleton DuckDB connection (reused)
tests/document_extraction_tests/     # pre-existing; NEW tests for workers + pipeline
dbt/models/staging/documents/
├── stg_pdf_document_version.sql     # NEW view over pdf.document_version
├── stg_pdf_processing_attempt.sql   # NEW view over pdf.processing_attempt
└── _documents__sources.yml          # extended with pdf schema sources + tests
dbt/models/app/
└── app_pdf_text_cleaned.sql         # NEW: cleaned Markdown + recomputed page offsets (FR-007)
data/pdf_cache/                      # NEW: raw PDF cache, keyed by content hash
```

**Structure Decision**: The repo already has a root-level `document_extraction/` package, a `utils/db_connection.py` singleton, and `tests/document_extraction_tests/`. The streaming architecture splits the work into two workers (`download_worker.py` and `extraction_worker.py`) coordinated by the cache and the orchestrator (`pipeline.py`). The cache is the only shared state; workers communicate via the filesystem.

## Architecture (feature-level, per constitution Principle V)

The pipeline uses a **streaming architecture** with a time-gated download worker and a continuous extraction worker, coordinated via the on-disk cache. One diagram combines the C4 Level 2 view (processes vs. data stores, constraints on arrows) with the internal modules of the pipeline process (L3 inset).

```mermaid
flowchart LR
    %% Legend:
    %%   rounded box = process (running code);  cylinder = data store
    %%   solid arrow = implemented flow, label = rate/constraint
    %%   dashed arrow = planned flow

    FTDK["ft.dk<br/>(PDF source)"]:::process

    subgraph pipeline_proc["Process: document_extraction.pipeline (long-lived, NEW)"]
        subgraph internals["Internal modules"]
            CFG["config.py<br/>rate limit, retry, allowlist, windows"]
            QUEUE["queue.py<br/>allowlisted PDFs, newest first"]
            DW["download_worker.py<br/>time-gated (FR-026), ≤5 req/s (FR-002)"]:::process
            EW["extraction_worker.py<br/>sequential 24/7 (FR-024)"]:::process
            STORE["storage.py<br/>append-only, atomic (FR-021)"]
            CFG --> QUEUE --> DW
            DW --> EW --> STORE
        end
    end

    subgraph stores["Data stores"]
        CACHE[("data/pdf_cache/&lt;sha256&gt;.pdf<br/>raw PDFs, write-once, retained")]:::store
        RAWDB[("DuckDB raw schema<br/>dlt-loaded, read-only")]:::store
        PDFDB[("DuckDB pdf schema<br/>document_version + processing_attempt<br/>append-only (NEW)")]:::store
        DEVDB[("DuckDB dev schema<br/>dbt views incl. app_pdf_text_cleaned")]:::store
    end

    LLM["LLM / NLP / chat<br/>(later features)"]:::process

    FTDK -->|"only in download windows"| DW
    RAWDB -->|"queue: allowlisted types, opdateringsdato desc (FR-001)"| DW
    DW -->|"SHA-256 keyed, write-once (FR-012)"| CACHE
    CACHE --> EW
    STORE -->|"atomic append (FR-021)"| PDFDB
    PDFDB --> DEVDB
    DEVDB -->|"cleaned text (FR-007)"| LLM

    classDef process rx:10,ry:10,stroke:#333
    classDef store stroke:#333
```

## Streaming Design (time-gated download, 24/7 extraction)

To accommodate the constraint that **download is only allowed in specific time windows** (weekends, and weekdays before 08:00 and after 17:00) while **processing is always allowed**, the pipeline uses a streaming architecture with two decoupled workers sharing a filesystem-based cache.

### Workers

| Worker | Schedule | Duty | Rate |
|--------|----------|------|------|
| `download_worker` | Only in allowed windows | Fetch PDFs from ft.dk, write to cache | ≤ 5 req/s (FR-002) |
| `extraction_worker` | 24/7 | Read from cache, extract, store to DB | ~0.34 docs/s (sequential, FR-024) |

### Coordination via cache

- The on-disk cache (`data/pdf_cache/<sha256>.pdf`) is the only shared state.
- `download_worker` appends to the cache during allowed windows.
- `extraction_worker` consumes from the cache continuously.
- No inter-process communication or database locks are needed.

### Time-gating logic

A helper in `time_utils.py` implements the windows:

```python
def is_allowed_download_window(dt: datetime) -> bool:
    if dt.weekday() >= 5:  # Sat=5, Sun=6
        return True
    hour = dt.hour
    return hour < 8 or hour >= 17
```

`download_worker` polls this function before each fetch; if the window is closed, it sleeps until the next window opens.

### Lifecycle

1. **Start**: `pipeline.py` launches both workers as threads/processes.
2. **Download windows**: both workers active; cache grows (download at ~5 req/s, extraction at ~0.34 docs/s → net +4.66 PDFs/s).
3. **Outside windows**: only `extraction_worker` active; cache shrinks at ~0.34 PDFs/s.
4. **Shutdown**: graceful stop on SIGTERM/SIGINT; `download_worker` finishes current fetch, `extraction_worker` finishes current document.

### Why streaming?

- **Maximizes download throughput**: Uses the full 5 req/s during the limited windows.
- **Respects constraints**: Extraction is always sequential (FR-024); downloads stay within the FR-002 rate limit and the FR-026 time windows.
- **Efficient use of time**: Download all 81,816 PDFs in ~4.5 hours of window time, then process 24/7 (~67 hours).
- **Simple**: No message queues or databases for coordination; cache on disk is sufficient.

## Phase 0: research.md (summary; full file: [research.md](research.md))

- **Extractor**: `pymupdf4llm` (AGPL licence; selected after a 31-document bake-off). It recovers **514 headings and 314 table rows** vs markitdown's 0 headings and 64 rows on the same corpus; it also produces reflowed paragraphs (0 mid-sentence line breaks vs 8,839) and zero double spaces. Trade-off: new dependency → constitution amendment (MINOR: 1.3.0 → 1.4.0) required. `markitdown` was rejected because it fails FR-006 (no headings, keeps line wrapping). `docling` was a close second (best soft-hyphen handling) but twice as slow.
- **Per-page vs whole-doc**: benchmark showed per-page splitting costs ~9% extra time on a 124-page document and yields exact page offsets; whole-doc conversion cannot provide reliable page mapping. Decision: per-page.
- **Throughput measurement** (SC-010, reference hardware class): 1-page documents ≈ 0.8 docs/s (dominated by ~1.1 s download); a 124-page appendix ≈ 0.02 docs/s (~50 s extraction). Conclusion: there is no processing-rate ceiling (FR-025 removed 2026-12-11; only the FR-002 fetch cap applies), and the measured numbers are recorded here as required by SC-010.
- **Corpus**: 434,578 PDFs; `format` casing is inconsistent (`PDF`/`pdf`); type distribution and final include/exclude list recorded in Technical Context. Bake-off scripts and outputs are archived in `/tmp/opencode/bakeoff/`.

## Phase 1: data-model.md and quickstart.md (summaries; full files: [data-model.md](data-model.md), [quickstart.md](quickstart.md))

Entities (all in the append-only `pdf` schema unless noted):

- `pdf.document_version`: one row per `(file_id, content_hash, extractor_name, extractor_version, extractor_config_hash)` — `file_id`, `document_id` (via `raw.file.dokumentid`), `source_url`, `date_modified` (`opdateringsdato`), `content_hash` SHA-256 of PDF bytes, `page_count`, `extractor_name/version/config_hash`, `extracted_at`, `raw_markdown`, `page_offsets` (int64[]), `page_classes` (varchar[]), `status` (complete/partial/no_text), quality metrics (`char_count`, `chars_per_page`, `non_alpha_ratio`, `language`, `approx_token_count`), `suspect_encoding` flag.
- `pdf.processing_attempt`: append-only log — `file_id`, `attempt_no`, `ts`, `status`, `error_type` (taxonomy per FR-019), `http_status`, `duration_ms`.
- dbt: `stg_pdf_document_version` (view), `stg_pdf_processing_attempt` (view), `app_pdf_text_cleaned` (per-page cleaning + recomputed offsets; current-version selection = latest `extracted_at` per `file_id`).

Source column mapping (verified against the read-only DB): `raw.file.id -> file_id`, `raw.file.filurl -> source_url`, `raw.file.opdateringsdato -> date_modified`, `raw.file.dokumentid -> document_id`, `raw.file.format -> file_format` (compare with `lower(format)='pdf'`), `raw.document.typeid -> raw.document_type.id -> type` (allowlist + tie-break).

## Complexity Tracking

| Added Complexity | Why Needed | Simpler Alternative Rejected Because |
|------------------|------------|-------------------------------------|
| Two workers (download + extraction) | Maximize download throughput during limited time windows; extraction runs 24/7 | Single-thread underutilizes 5 req/s download capacity and would require ~194 hours of download windows vs 4.5 hours |
| Time-gating logic | Download only allowed in specific windows | Cannot violate operational constraint |
| New dependency `pymupdf4llm` (AGPL) | Only tested extractor that meets FR-006 (headings/tables) | `markitdown` fails FR-006; requires constitution amendment (MINOR 1.3.0→1.4.0) |

The streaming architecture adds worker coordination via the cache, but the cache is already required by FR-012, and the time-gating is a hard operational constraint. The added complexity is justified by the 40× reduction in required download window time.

## Next steps

1. User explicitly accepts the mermaid diagram above (constitution Principle V).
2. `/speckit.tasks` generates tasks.md with per-task tests (constitution Principle IV requires the task-to-test overview to be approved before tasks.md is written).
3. `/speckit.implement` builds `document_extraction/` + dbt models + tests; `ARCHITECTURE.md` is updated in the same change.
