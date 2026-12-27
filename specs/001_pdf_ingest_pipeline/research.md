# Research: PDF Ingest Pipeline (Phase 0)

Date: 2026-11-14. All database figures were measured read-only against `data/data.duckdb` (constitution Database Rules).

## Decision: extractor = pymupdf4llm (per-page, AGPL)

- **Decision**: Use `pymupdf4llm` (v2.1, AGPL licence) for Markdown extraction with `page_chunks=True` for per-page output and exact `page_offsets`. `pymupdf4llm` is **not** already a dependency, so a constitution amendment (MINOR: 1.3.0 → 1.4.0) is required. **Licence note (decided 2026-12-10)**: the pipeline is internal-only; it does not distribute `pymupdf4llm` and does not offer it as a network service, so AGPL obligations (source disclosure / §13) are not triggered. Revisit if the pipeline code is ever distributed or exposed as a service.
- **Rationale**: After a 31-document bake-off across 8 real ft.dk types plus a 124-page lovforslag appendix, `pymupdf4llm` produced **514 headings and 314 table rows** vs markitdown's 0 headings and 64 rows on the same corpus; it also reflows paragraphs (0 mid-sentence line breaks vs 8,839) and zero double spaces. Page-exact offsets are required by FR-008/SC-008; `page_chunks=True` yields one chunk per page, fitting `page_offsets` perfectly.
- **Alternatives considered**:
  - `markitdown` (v0.1.5, already in `pyproject.toml`): produces no headings, keeps physical line wrapping and double spaces; **rejected because it fails FR-006** (structure preservation).
  - `docling`: 504 headings, best soft-hyphen handling (1 vs 49 artefacts), but twice as slow (0.77 vs 0.37 s/page), downloads models at runtime (reproducibility concern), and performs OCR by default (out of scope). Close second; can be swapped later via the versioned extractor key (FR-011).
  - Whole-document conversion + heuristic offset mapping: rejected, offsets would be unreliable.
- **Benchmark** (31 docs, 267 pages): pymupdf4llm 99.7 s total (0.37 s/page); markitdown 129.3 s (0.48 s/page); docling 204.9 s (0.77 s/page). Speed is acceptable for sequential extraction (FR-024).

## Decision: measured sequential speed (SC-010) — no processing-rate limit

- **Measured** (sequential, single document at a time, FR-024): 1-page documents ≈ **0.8 docs/s** (dominated by ~1.1 s download at the 5 req/s cap); a 124-page appendix ≈ **0.02 docs/s** (~50 s extraction, ~698k chars).
- **Conclusion**: FR-025 (end-to-end ≤ 5 docs/s) was **removed on 2026-12-11** — there is no processing-rate limit, only the FR-002 fetch cap (5 req/s). With sequential extraction (FR-024), end-to-end throughput is structurally bounded at or below the fetch rate, so a separate processing ceiling was redundant. These measured numbers satisfy SC-010's "measure and record" requirement on the reference hardware class. Quality-first per user's 2026-11-14 clarification. Note: the ~0.34 docs/s figure quoted in plan.md is an **unweighted planning placeholder, not a measurement**; the corpus-weighted sequential throughput must be measured on the first full run and recorded per SC-010.

## Decision: corpus scope (resolves "corpus size unknown")

- `raw.file` contains 662,406 files; **434,578 have `lower(format)='pdf'`**. Note: `format` is stored inconsistently (`PDF` 434,517 vs `pdf` 61), so all selection must use `lower(format)='pdf'`.
- PDFs by document type (distinct files, verified read-only 2026-12-10, joined via `raw.file.dokumentid -> raw.document -> raw.document_type`): Spørgsmål 94,556; Svar 79,794; Bilag 56,410; Kommissionsforslag 10,247; Forslagstekst 7,691; Aktstykke 5,086; Fremsættelsestale 1,293; Ministerredegørelse 332; Notat 316; Forespørgsel 263; Beretning 190; Redegørelse 111; Rådsmødedokument 74; Statsrevisorbemærkning 70; Grundnotat 66; § 20-spørgsmål 34; Tekstdel 7; EU-note 4. Only 18 of the 28 document types currently have any PDFs.
- **178,034 PDFs (41% of all PDFs) have a `dokumentid` with no matching `raw.document` row** and therefore no document type (verified read-only 2026-12-10). They can never match the type allowlist and are not fetched.
- `opdateringsdato` range for PDFs (identical for all PDFs and for the in-scope subset): 2020-02-13 → 2026-06-09, timestamps in Europe/Copenhagen; no in-scope PDF has a NULL `opdateringsdato`.
- After user review, **13 types excluded** (Spørgsmål, Svar, Forespørgsel, § 20-spørgsmål, Referat, Rådsmødedokument, Stedfortræderbrev, Formandsmeddelelse, Dagsorden, Tekstdel, Orlovsansøgning, Ugeplan, Andet — of which only 6 currently have PDFs) and **15 types included** (ranked: Forslagstekst, Kommissionsforslag, Aktstykke, Fremsættelsestale, Redegørelse, Ministerredegørelse, Beretning, Statsrevisorbemærkning, Indstilling til EB, Godkendelsesindstilling, Bilag, Grundnotat, Notat, Info-note, EU-note — of which 12 currently have PDFs). **In-scope total verified by query: 81,816 PDFs.** Fetch order: `opdateringsdato` desc across the 15 included types, type rank breaks ties (spec FR-001 as clarified 2026-11-07 and 2026-11-14).

## Decision: storage layout

- **Decision**: Append-only schema `pdf` in `data/data.duckdb` with `pdf.document_version` and `pdf.processing_attempt`; raw PDF cache at `data/pdf_cache/<sha256>.pdf`. dbt adds `stg_pdf_*` views and `app_pdf_text_cleaned` (cleaning per FR-007, current version = latest `extracted_at` per `file_id` per clarified FR-011).
- **Rationale**: constitution Principle III — the loaded/extracted layer is never modified; cleaning and current-version derivation live in dbt. Disk cache enables re-extraction without re-downloading (FR-012/SC-009).
- **Alternatives considered**: storing extracted text in dlt-managed `raw` schema (rejected: dlt owns that schema); updating a `superseded` flag in place (rejected: violates append-only raw layer).

## Open items for tasks.md (not research)

- Retry-cap/cooldown defaults and `failed_permanent` reset mechanics (append-only log → reset is a new log row).
- SC-001 sample script (random stratified by year × type, ≥200 docs, maintainer spot-check).
