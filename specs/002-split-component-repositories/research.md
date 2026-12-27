# Research: Split Component Repositories

Findings come from the working tree, git history and a read-only inspection of `data/data.duckdb` on 2026-12-27.

## R1. Component boundaries (user decision)

- **Decision**: Four repositories: `ingestion`, `transform`, `api`, `webapp`. `D-Dedenbach/poli` remains as the root coordination repository.
- **Rationale**: Follows the data flow, and each boundary already is (or nearly is) a database or HTTP interface.
- **Alternatives**: Separate OData and PDF ingestion (more coordination); three repositories with `data` = ingestion + transform (leaves one large repo).

## R2. Repository layout (user decision)

- **Decision**: Independent clones under `components/`, ignored by the root repo, pinned in `components.toml`.
- **Rationale**: Ordinary git inside each component. `components/` avoids a name clash with the existing `webapp/` package (spec edge case).
- **Alternatives**: Git submodules (detached checkouts and pointer commits); clones directly in the root (more ignore rules, collides with current directories during migration).

## R3. History (user decision)

- **Decision**: Preserve history for `ingestion` only, using `git filter-repo` on a fresh clone. `transform`, `api` and `webapp` start with one commit that names the source commit and paths in `poli`.
- **Rationale**: User choice. Full history stays available in `poli`, which is never rewritten.
- **Note**: `git filter-repo` does not follow renames, so former paths must be listed: `src/__init__.py`, `src/ingest_dlt.py`, `src/pipelines.py`, `src/sources.py`, `dlt/`. `src/ft_dk_pipeline/state.json` is excluded.
- **Tooling**: One-off, `uv run --with git-filter-repo git filter-repo ...`. Not added to any dependency list.

## R4. Coupling found today

| Coupling | Resolution |
|----------|------------|
| `document_extraction` imports `utils/db_connection.py` | Moves to `ingestion` |
| `transform_scripts/classifier.py` imports `backend/configs/database.py` and `utils/categorization_utils.py` | Utils move to `transform`; DB path comes from `POLI_DB_PATH`; `database.py` is dropped |
| `backend/configs/categories.yml` is read only by the classifier, not by the API | Moves to `transform/configs/` |
| `dbt/profiles.yml` hardcodes an absolute user path | `env_var('POLI_DB_PATH')` |
| `run_api.py`, `ingest_dlt.py`, `document_extraction/config.py` use paths relative to the repo | Environment variables (R5) |
| Web app hardcodes `http://localhost:5000` | `POLI_API_URL`, same value as default |
| Root `conftest.py` edits `sys.path` | Moves to `ingestion` |

## R5. Shared data location

- **Decision**: `data/` stays in the root repo and is not moved. Components receive absolute paths through `POLI_DB_PATH` and `POLI_PDF_CACHE_DIR`. `scripts/workspace.py env` writes them to a gitignored root `.env`, used with `uv run --env-file`.
- **Rationale**: `duckdb.connect` silently creates a missing file, so a wrong relative path would produce an empty database. Components therefore fail if the variable is unset; readers also fail if the file is missing, and ingestion fails if the parent directory is missing.
- **Alternatives**: Relative defaults such as `../../data` (depends on the working directory, which differs for dbt); a `data` repository (would version a 455 MB database).
- **Constraints**: dbt sources say `database: data`, so every database file, including test fixtures, must be named `data.duckdb`. All components must pin the same DuckDB version (currently 1.5.2).

## R6. Interface contracts

- **Decision**: Small TOML files listing the tables or fields and their types. The provider owns the canonical file; each consumer vendors a copy of the part it uses. The root check verifies that each consumer copy is a compatible subset of the provider file.
- **Rationale**: Readable, needs only `tomllib`, lets a consumer build test fixtures without the provider checked out, and detects incompatibility before any code runs.
- **Alternatives**: JSON Schema or OpenAPI diff tools (new dependencies, do not cover database tables); a shared contracts package (fifth repository, lockstep releases).

## R7. Python packaging

- **Decision**: Each component has its own `pyproject.toml`, `uv.lock`, `.venv` and `.python-version` (3.12). Existing import package names are kept. `torch` and `transformers` go into an optional `classifier` dependency group in `transform`.
- **Rationale**: Independent setup with no code renames; default setup stays fast (SC-002).
- **Alternatives**: A uv workspace (one lock file, which ties the repositories together).

## R8. dlt incremental state

- **Decision**: Keep pipeline names (`ft_dk_<source>`) and dataset name (`raw`).
- **Rationale**: Incremental state is keyed on the pipeline name and stored locally and in `raw._dlt_pipeline_state`, so moving the code does not trigger a full reload (Principle II).

## R9. Publication

- **Finding**: `D-Dedenbach/poli` is public. `gh` currently returns HTTP 401, so `gh auth login` is needed before repositories can be created.
- **Decision (user, 2026-12-27)**: All four new repositories will be public. Creating them still needs explicit confirmation during implementation. A secret scan of the content and history precedes each push.
- **Licence (user, 2026-12-27)**: `poli-ingestion` and `poli` are licensed AGPL-3.0. `poli` is pushed before extraction so that source pointers resolve.
- **AGPL**: The constitution says to revisit the `pymupdf4llm` AGPL position if the pipeline code is distributed. A public `poli-ingestion` distributes it, so a licence for that repository (an AGPL-compatible one is the expected choice) and an updated constitution note are needed before its first push.

## R10. Precondition: uncommitted work

`document_extraction/`, most of its tests, three dbt models, a dbt test, `utils/db_connection.py`, `conftest.py` and parts of feature 001 are untracked or modified. They must be reviewed and committed to `poli` before extraction, or they get no history and can be lost.
