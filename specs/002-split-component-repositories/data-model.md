# Data Model: Split Component Repositories

The split does not change any database table. This document covers the component inventory, the source column mappings, and the coordination entities.

## Component inventory

All paths are relative to the current `poli` root.

| Current path | Destination |
|--------------|-------------|
| `dlt_pipelines/`, `document_extraction/`, `conftest.py` | ingestion (same names) |
| `utils/__init__.py`, `utils/db_connection.py` | ingestion (`utils/`) |
| `tests/document_extraction_tests/` | ingestion `tests/pipeline/` |
| `exploration/extract_pdf.ipynb` | ingestion `exploration/` |
| `dbt/` (without `.user.yml`, `target/`, `logs/`, `dbt_packages/`) | transform `dbt/` |
| `transform_scripts/` | transform (same name) |
| `utils/__init__.py`, `utils/categorization_utils.py` | transform `utils/` |
| `backend/configs/categories.yml` | transform `configs/categories.yml` |
| `exploration/classification_labelling_export.py`, `party_vote_extractions.ipynb`, `zeroshot_classifier.ipynb` | transform `exploration/` |
| `backend/__init__.py`, `backend/run_api.py` | api `backend/` |
| `backend/configs/database.py`, `backend/configs/__init__.py` | removed (replaced by `POLI_DB_PATH`) |
| `webapp/`, `rxconfig.py`, `assets/` | webapp (same names) |
| `specs/`, `.specify/`, `.github/`, `.opencode/`, `AGENTS.md`, `ARCHITECTURE.md`, `README.md`, `LICENSE`, `datamodel.drawio` | root (stays) |
| `dbt/packages.yml`, `dbt/package-lock.yml` | removed (unused `dbt_utils` package) |
| `pyproject.toml`, `uv.lock`, `.python-version`, `.gitignore` | root keeps a reduced version; each component gets its own |
| `data/` (database, PDF cache) | root, not moved, not committed |
| `logs/`, `.web/`, `.states/`, `__pycache__/`, `.pytest_cache/`, `.ipynb_checkpoints/`, `.venv/` | generated, excluded |
| `.vscode/` | environment-specific, excluded |

`utils/__init__.py` is the only file copied to two components (an empty package marker).

## Ownership and checkout needs

| Component | Purpose | Excludes | Tests need | Running needs |
|-----------|---------|----------|------------|---------------|
| ingestion | Load OData and PDF data as raw | Transformations | Itself | Network, `POLI_DB_PATH`, `POLI_PDF_CACHE_DIR` |
| transform | dbt models and classification | Loading, serving | Itself | A database with `raw` and `pdf` |
| api | Read-only HTTP access | Transformations | Itself | A database with `dev.app_*` |
| webapp | Display | Database access | Itself | A running API |

No component is required for another component's tests. The whole-project check requires all four.

## Source tables and column mappings

Columns and types are listed in [contracts/raw.toml](contracts/raw.toml) and [contracts/pdf.toml](contracts/pdf.toml).

| Source table | dbt staging model (column renames are in its SQL) |
|--------------|---------------------------------------------------|
| raw.actors, raw.actor_types, raw.actor_actor, raw.actor_actor_roles | stg_actors, stg_actor_types, stg_actor_actor, stg_actor_actor_role |
| raw.case, raw.case_category, raw.case_status, raw.case_type | stg_case, stg_case_category, stg_case_status, stg_case_type |
| raw.case_step, raw.case_step_status, raw.case_step_type | stg_case_step, stg_case_step_status, stg_case_step_type |
| raw.case_document, raw.case_document_role, raw.case_step_document | stg_case_document, stg_case_document_role, stg_case_step_document |
| raw.document, raw.document_category, raw.document_status, raw.document_type, raw.document_change | stg_document, stg_document_category, stg_document_status, stg_document_type, stg_document_change |
| raw.file | stg_file (also read by the PDF fetch queue inside ingestion) |
| raw.meeting, raw.meeting_status, raw.meeting_type | stg_meeting, stg_meeting_status, stg_meeting_type |
| raw.votes, raw.vote_types | stg_poll, stg_poll_type |
| raw.member_votes, raw.member_vote_types | stg_vote, stg_vote_type |
| raw.periods | stg_periods |
| pdf.document_version, pdf.processing_attempt | stg_pdf_document_version, stg_pdf_processing_attempt |

## Coordination entities

| Entity | Fields | Rules |
|--------|--------|-------|
| Component | name, path, url, rev, test, provides, consumes | [components-manifest.md](contracts/components-manifest.md) |
| Interface contract | name, version, provider, tables or fields with types | [compatibility rule](contracts/README.md#compatibility-rule) |
| Migration decision | subject, decision, rationale | Recorded in [research.md](research.md) and the inventory above |

## Migration states per component

`in root` → `extracted` → `verified` → `published` → `pinned` → `removed from root`

Before `removed from root`, rollback means discarding the component clone or repository; `poli` is unchanged. After it, rollback means reverting the cutover commit.
