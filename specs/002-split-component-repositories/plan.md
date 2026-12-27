# Implementation Plan: Split Component Repositories

**Branch**: `002-split-component-repositories` | **Date**: 2026-12-27 | **Spec**: [spec.md](spec.md)

**Status**: Plan complete. Low-level diagram accepted by the maintainer on 2026-12-27 (Principle V). New repositories will be public.

**Input**: Feature specification from `specs/002-split-component-repositories/spec.md`

## Summary

Split `poli` into four repositories (`ingestion`, `transform`, `api`, `webapp`) cloned under `components/`. `poli` stays as the coordination repository: specs, documentation, the data directory, a version manifest, a workspace script and whole-project checks. Components interact only through four versioned contracts. History is preserved for `ingestion`; the others start fresh with a pointer to their origin. No business behaviour changes. See [research.md](research.md).

## Technical Context

**Language/Version**: Python 3.12, managed with uv

**Primary Dependencies**: unchanged: dlt, pymupdf4llm, dbt-duckdb, FastAPI, Reflex. No new runtime dependency. `git-filter-repo` is used once during migration.

**Storage**: DuckDB `data/data.duckdb` (version 1.5.2 in all components), PDF cache `data/pdf_cache`; both stay in the root

**Testing**: pytest per component, `dbt test`, workspace checks in the root

**Target Platform**: Linux, local execution

**Project Type**: multi-repository data pipeline with web application

**Performance Goals**: component setup within 15 minutes (SC-002)

**Constraints**: never delete or overwrite the database; raw data unchanged; `poli` history not rewritten; publication needs explicit confirmation

**Scale/Scope**: about 100 tracked and untracked source files; database about 455 MB; 4 new repositories

## Constitution Check

| Rule | Before research | After design |
|------|-----------------|--------------|
| I. Data-centric: reproducible, idempotent, traceable | Pass | Pass: each component has a lock file; loading logic unchanged |
| II. Incremental loading | Pass | Pass: pipeline and dataset names unchanged (R8) |
| III. Raw data not modified | Pass | Pass |
| IV. Test-first, stated test commands | Amendment needed | Amendment needed: commands run inside components; `dbt test` path moves |
| V. Documentation first, diagram accepted | Open | Pass: accepted 2026-12-27 |
| Tech stack changes need amendment | Pass | Pass: no new technology in the application |
| Database at `data/data.duckdb`, never deleted | Pass | Pass: not moved; verification uses a copy |
| Prefer the simplest solution | Justify | Justified in Complexity Tracking |

**Required amendment (before implementation)**: update Principle IV commands and the matching sections of `AGENTS.md` to the component paths, and state where `dbt test` runs. Also revise the `pymupdf4llm` AGPL note, because `poli` and `poli-ingestion` publish that code (R9). This is a MINOR version bump and needs maintainer approval.

## Low-Level Architecture

Solid boxes are existing code that moves or stays. Dashed boxes are new.

```mermaid
flowchart TD
    subgraph root["poli (root repository)"]
        DOCS["specs, docs, .specify"]
        MAN["components.toml"]:::new
        WS["scripts/workspace.py<br/>tests/workspace"]:::new
        ENV[".env (generated, ignored)"]:::new
        DB[("data/data.duckdb<br/>raw, pdf, dev")]
        CACHE["data/pdf_cache"]

        subgraph ing["components/ingestion (history kept)"]
            DLT["dlt_pipelines"]
            PDFX["document_extraction<br/>utils/db_connection"]
        end
        subgraph tra["components/transform"]
            DBT["dbt"]
            CLS["classifier + categories.yml"]
        end
        subgraph apic["components/api"]
            API["backend/run_api.py"]
        end
        subgraph web["components/webapp"]
            RX["webapp (Reflex)"]
        end
    end

    ODA["Folketinget OData API"] --> DLT
    ODA --> PDFX
    DLT -->|"raw contract"| DB
    DB -->|"raw.file"| PDFX
    PDFX --> CACHE
    PDFX -->|"pdf contract"| DB
    DB --> DBT
    DBT -->|"marts contract"| DB
    DB --> CLS
    DB --> API
    API -->|"polls-api contract"| RX
    MAN --> WS
    WS -.->|"sync, check"| ing
    WS -.->|"sync, check"| tra
    WS -.->|"sync, check"| apic
    WS -.->|"sync, check"| web
    WS --> ENV

    classDef new stroke-dasharray: 5 5
```

The four component repository boundaries are also new.

## Architecture Decisions

| Decision | Why | Upside | Downside |
|----------|-----|--------|----------|
| Four components split along the data flow | Existing seams are database and HTTP interfaces | Little code change | Ingestion mixes OData and PDF concerns |
| Independent clones in `components/` pinned by `components.toml` | Ordinary git per component | Simple daily work; optional partial checkout | Versions are enforced by our script, not by git |
| History only for `ingestion` | User decision | Less migration work | `git log` for other components means looking in `poli` |
| `data/` stays in the root, paths from environment variables | Data is shared and must not move | No data migration; no silently created empty database | Components need the variables to run |
| TOML contracts, owned by provider, copied by consumer | Detect incompatibility without extra tools | Components test alone | Copies can lag; only tables, fields and types are checked, not meaning |
| Separate lock file per component | Independent setup and release | Smaller environments | Upgrades repeated four times; DuckDB must be kept aligned |
| Keep `utils` and other package names | Avoid rename churn | Existing imports and tests work | Two components each have a `utils` package |
| Root depends on `duckdb`; dbt, API and web app run inside their component | The workspace checks must read and write DuckDB | Simple; small root environment; live database opened read-only | One more place to keep the DuckDB version aligned |
| `poli` is licensed AGPL-3.0 and pushed before extraction | New repositories point to `poli` commits, which publishes the `pymupdf4llm` code | Source pointers resolve; consistent with `poli-ingestion` | Copyleft applies to the root repository |
| Keep the single DuckDB file | Splitting storage is out of scope | No behaviour change | Components stay coupled through one file and its write lock |

## Migration Sequence

Each step ends with its checks passing.

0. **Preconditions**: `gh auth login`. `poli` and `poli-ingestion` are licensed AGPL-3.0 (R9).
1. **Amend** the constitution and `AGENTS.md`.
2. **Commit** the reviewed outstanding work (R10).
3. **Baseline**: tag `pre-split`; snapshot the database, build it with the pre-split dbt code, record `raw`/`pdf` row counts and the `/polls/latest` response; push `poli` and the tag.
4. **Define boundaries**: inventory, manifest and compatibility check.
5. **Extract ingestion** with history, add its contracts and tests, verify, publish, pin.
6. **Extract transform, api and webapp**; for each: verify, publish, pin.
7. **Coordinate**: whole-project checks and parity with the baseline.
8. **Cut over the root**: remove moved code and update `README.md` and `ARCHITECTURE.md` in one commit. Run [quickstart.md](quickstart.md). Rollback: revert the cutover commit.

Rollback for steps 5 to 7: discard the component clone or repository, since the code in `poli` is still unchanged.

## Behaviour and Test Notes

- `tests/api` and `tests/pipeline` do not exist today (only extraction tests). The `api` component needs tests of current behaviour before its move; `ingestion` needs a contract test running recorded OData samples through dlt; `webapp` needs a loader test.
- Known gaps move unchanged: broken `GET /votes/{actor_id}`, missing classifier tables, the API holding a lock on the database. Each needs its own feature.
- SC-006 (contributor survey) and the timing part of SC-002 are checked manually after migration.

## Project Structure

### Documentation (this feature)

```text
specs/002-split-component-repositories/
├── plan.md
├── research.md
├── data-model.md
├── quickstart.md
├── contracts/
└── tasks.md          # created by /speckit-tasks
```

### Source Code

```text
poli/                          # root repository
├── components.toml
├── scripts/workspace.py
├── tests/workspace/
├── specs/  .specify/  *.md
├── data/                      # unchanged, ignored
└── components/                # ignored
    ├── ingestion/             # dlt_pipelines/ document_extraction/ utils/ contracts/ tests/pipeline/
    ├── transform/             # dbt/ transform_scripts/ utils/ configs/ contracts/ tests/
    ├── api/                   # backend/ contracts/ tests/api/
    └── webapp/                # webapp/ rxconfig.py assets/ contracts/ tests/
```

Every component also has its own `pyproject.toml`, `uv.lock`, `.python-version`, `.gitignore` and `README.md` (prerequisites, setup, checks, expected output).

**Structure Decision**: as above; the file-by-file mapping is in [data-model.md](data-model.md#component-inventory).

## Complexity Tracking

| Violation | Why Needed | Simpler Alternative Rejected Because |
|-----------|------------|-------------------------------------|
| Five repositories instead of one | Required by the spec | One repository with folders does not meet the request |
| Workspace script and manifest | Pinned, compatible versions (FR-007, FR-008) | Manual coordination cannot detect incompatibility |
| Contract files with consumer copies | Components test alone (SC-003, SC-004) | Importing from a sibling repository breaks independence |
