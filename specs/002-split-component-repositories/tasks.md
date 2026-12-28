---
description: "Task list for splitting poli into component repositories"
---

# Tasks: Split Component Repositories

**Input**: Design documents from `specs/002-split-component-repositories/`

**Prerequisites**: [plan.md](plan.md), [spec.md](spec.md), [research.md](research.md), [data-model.md](data-model.md), [contracts/](contracts/), [quickstart.md](quickstart.md)

**Test plan approved**: 2026-12-27 (constitution and `AGENTS.md` amendment approved the same day; revised test list after `/speckit-analyze` approved the same day)

**Tests**: A task is done only when all of its tests pass. Write the tests first and see them fail. Characterization tests of existing behaviour must pass before and after the move.

**Format**: `[ID] [P?] [Story?] Description`. **[P]** means it can run in parallel with other [P] tasks of the same phase.

**Paths**: relative to the `poli` root. Component test paths start with `components/<name>/`.

## Rules for every task

- Never delete, overwrite, move or write to `data/data.duckdb`. Work on a copy in `data/verify/data.duckdb`.
- Do not rewrite the history of `poli`.
- Do not create or push a repository without the user's explicit confirmation.
- Python runs through `uv run`; packages are installed with `uv` into the relevant `.venv`.
- Every `pyproject.toml` pins `duckdb==1.5.2` and requires Python 3.12.
- Move code unchanged apart from what a task describes. Known gaps (broken `GET /votes/{actor_id}`, missing classifier tables, API database lock) stay as they are.

---

## Phase 1: Setup

- [X] T001 Amend `.specify/memory/constitution.md` (MINOR version bump, sync report) and `AGENTS.md`: ingestion tests run as `uv run pytest tests/pipeline` in `components/ingestion`, API tests as `uv run pytest tests/api` in `components/api`, `uv run dbt test` in `components/transform/dbt`, workspace tests as `uv run pytest tests/workspace` in the root; replace the `pymupdf4llm` AGPL note to say `poli` and `poli-ingestion` are public and licensed AGPL-3.0
  - Tests: N/A - documentation only
- [X] T002 Review the outstanding work with the user and commit it in logical commits (`document_extraction/`, `utils/db_connection.py`, `conftest.py`, `tests/document_extraction_tests/`, `dbt/`, `webapp/webapp.py`, `specs/`, Spec Kit files); check that no secret, database or PDF is staged
  - Tests: `tests/workspace/test_repo_hygiene.py::test_no_secrets_database_or_pdf_tracked` - no `.env`, secret, `*.duckdb` or PDF file is tracked
  - Tests: `tests/document_extraction_tests/test_db_connection.py::test_connect_establishes_connection` - passes, together with the rest of `tests/document_extraction_tests`, on a fresh clone of the resulting commit

## Phase 2: Foundational (blocks all user stories)

- [X] T003 Add `scripts/capture_baseline.py` and an AGPL-3.0 `LICENSE`, add `components/`, `.env` and `data/` to `.gitignore`, set pytest `testpaths = ["tests"]` in `pyproject.toml`, commit and tag `pre-split`. Then capture the baseline to `data/verify/baseline/`: save a snapshot as `data/verify/baseline/data.duckdb`, run `dbt build` on the snapshot with the pre-split code, and record its `raw` and `pdf` row counts and `GET /polls/latest?limit=100`. The script runs dbt and a temporary copy of `backend/run_api.py` against the snapshot in the current environment (the current paths are hardcoded). If any model fails to build, including `app_par_session_polls`, stop and ask the user. After the user confirms, push the `poli` commits and the `pre-split` tag
  - Tests: `tests/workspace/test_baseline.py::test_capture_leaves_source_db_unchanged` - the source database is byte-identical afterwards, and the snapshot, counts and response are saved
  - Tests: `tests/workspace/test_baseline.py::test_source_commit_is_on_origin` - the `pre-split` commit and tag are on `origin`

**Checkpoint**: clean, tagged tree with a recorded baseline.

---

## Phase 3: User Story 1 - Define Component Boundaries (P1)

**Goal**: every project area has one owner and every exchange between components is a checked interface.

**Independent test**: `uv run pytest tests/workspace/test_inventory.py tests/workspace/test_manifest.py tests/workspace/test_contracts.py`

- [X] T004 [P] [US1] Create `specs/002-split-component-repositories/inventory.toml` from the table in `data-model.md`: each path prefix maps to `ingestion`, `transform`, `api`, `webapp`, `root` or an exclusion with a reason
  - Tests: `tests/workspace/test_inventory.py::test_every_pre_split_file_has_one_destination` - every file in `git ls-tree -r pre-split` has a destination or explicit exclusion; only `utils/__init__.py` may have two
- [X] T005 [US1] Create `components.toml` and its loader in `scripts/workspace.py` (the loader uses the standard library only) per `contracts/components-manifest.md`: "`name` and `path` are unique; `rev` is a full SHA; every consumed name has exactly one provider". `rev` may be empty only until the component is first pinned
  - Tests: `tests/workspace/test_manifest.py::test_loads_valid_manifest` - the four components load with url, path, rev, test, provides and consumes
  - Tests: `tests/workspace/test_manifest.py::test_rejects_invalid_manifest` - duplicate name or path, short SHA, missing provider and duplicate provider are rejected
- [X] T006 [US1] Add contract compatibility checking to `scripts/workspace.py` for `tables` and `fields` contracts: "the major versions are equal, the provider minor version is at least the consumer minor version, and every table/field the consumer lists exists in the provider file with the same type"
  - Tests: `tests/workspace/test_contracts.py::test_accepts_compatible_subset` - a consumer subset with equal major and older-or-equal minor passes
  - Tests: `tests/workspace/test_contracts.py::test_reports_every_incompatibility` - removed column, changed type, renamed API field, major bump and older provider minor are each reported

**Checkpoint**: boundaries are reviewable and enforceable before any code moves.

---

## Phase 4: User Story 2 - Work with Components Independently (P1)

**Goal**: four repositories under `components/`, each set up and tested on its own.

**Independent test**: clone one component into an empty directory, `uv sync`, run its test command; no sibling and no `data/data.duckdb`.

Every publish task writes a component `README.md` (prerequisites, setup, checks, expected output, inclusions and exclusions) and `.gitignore`, scans content and history for secrets, asks for confirmation, creates a public GitHub repository, pushes, and pins it with `uv run python scripts/workspace.py pin <name>`.

- [X] T007 [US2] Add `env`, `sync`, `status` and `pin` to `scripts/workspace.py` per `contracts/workspace-cli.md`: `env` writes absolute `POLI_DB_PATH` and `POLI_PDF_CACHE_DIR` plus `POLI_API_URL` to `.env`, keeping existing values; `sync` never discards local changes; `pin` fails on uncommitted or unpushed changes
  - Tests: `tests/workspace/test_cli.py::test_env_writes_absolute_paths_and_keeps_existing` - absolute paths are written and user values survive
  - Tests: `tests/workspace/test_cli.py::test_sync_checks_out_pin_and_skips_dirty` - clean clones move to the pin; dirty ones are untouched and reported
  - Tests: `tests/workspace/test_cli.py::test_pin_refuses_uncommitted_or_unpushed` - the manifest is unchanged in both cases

### Ingestion (history preserved)

- [X] T008 [US2] Run `uv run --with git-filter-repo git filter-repo` on a fresh clone into `components/ingestion`, keeping `dlt_pipelines/`, `document_extraction/`, `conftest.py`, `utils/__init__.py`, `utils/db_connection.py`, `exploration/extract_pdf.ipynb`, `tests/document_extraction_tests/` (renamed to `tests/pipeline/`) and the former paths `src/__init__.py`, `src/ingest_dlt.py`, `src/pipelines.py`, `src/sources.py`, `dlt/`; exclude `src/ft_dk_pipeline/state.json`; add `pyproject.toml`, `uv.lock` and `.python-version`; name the source commit of `poli` in the first new commit
  - Tests: `components/ingestion/tests/pipeline/test_db_connection.py::test_connect_establishes_connection` - passes, together with the whole moved suite, in the new environment
  - Tests: `tests/workspace/test_inventory.py::test_ingestion_files_and_history` - expected files exist and commits from before the split are retained
- [X] T009 [US2] In `components/ingestion/dlt_pipelines/ingest_dlt.py` and `document_extraction/config.py`, take paths from `POLI_DB_PATH` and `POLI_PDF_CACHE_DIR`; fail if unset or if the parent directory is missing. Keep pipeline names `ft_dk_<source>` and dataset `raw`
  - Tests: `components/ingestion/tests/pipeline/test_config.py::test_fails_when_unset_or_parent_missing` - clear error and no database or directory created
  - Tests: `components/ingestion/tests/pipeline/test_config.py::test_uses_configured_paths` - both loaders use the given paths
- [X] T010 [US2] Add `components/ingestion/contracts/raw.toml` and `pdf.toml` from the feature `contracts/`; the recorded samples hold a non-null value for every contract column (dlt creates no column for all-null values)
  - Tests: `components/ingestion/tests/pipeline/test_contracts.py::test_dlt_output_matches_raw_contract` - recorded OData samples run through the dlt resources into a temporary database, without network, produce every contract table, column and type
  - Tests: `components/ingestion/tests/pipeline/test_contracts.py::test_pdf_schema_matches_contract` - `ensure_schema` produces the `pdf` contract
- [X] T011 [US2] Add the AGPL-3.0 `LICENSE` and `README.md` to `components/ingestion`, scan, publish `D-Dedenbach/poli-ingestion` and pin it in `components.toml`
  - Tests: `tests/workspace/test_publish.py::test_fresh_clone_passes[ingestion]` - the pinned `rev`, cloned from GitHub into an empty directory, passes `uv sync` and its tests

### Transform

- [X] T012 [P] [US2] Create `components/transform` with `dbt/` (without `.user.yml`, `target/`, `logs/`, `dbt_packages/`), `transform_scripts/`, `utils/categorization_utils.py`, `utils/__init__.py`, `configs/categories.yml`, the three classification files in `exploration/`, and its own `pyproject.toml` with `torch` and `transformers` in an optional `classifier` group. Point the utils at `configs/categories.yml`, replace the `backend.configs.database` import with `POLI_DB_PATH` (fail if unset or file missing), and import `transformers` lazily. In `exploration/classification_labelling_export.py` and `zeroshot_classifier.ipynb`, replace the `backend.configs.database` import with `POLI_DB_PATH`. First commit names the source commit and paths
  - Tests: `components/transform/tests/test_categorization.py::test_loads_categories_from_configs` - names, slugs and version load from the new location
  - Tests: `components/transform/tests/test_classifier.py::test_uses_configured_db_and_fails_if_missing` - runs without `torch`; no database is created
  - Tests: `components/transform/tests/test_exploration.py::test_no_reference_to_removed_modules` - no exploration file refers to `backend.configs`
- [X] T013 [US2] Set `dbt/profiles.yml` to `env_var('POLI_DB_PATH')`; add `contracts/consumed/raw.toml`, `contracts/consumed/pdf.toml`, `contracts/marts.toml`; add `tests/conftest.py` that builds a fixture named `data.duckdb` (sources use `database: data`) from the consumed contracts with rows yielding at least one poll. Delete the unused `dbt/packages.yml` and `dbt/package-lock.yml` in `components/transform`
  - Tests: `components/transform/tests/test_dbt_build.py::test_seed_build_and_test_on_fixture` - `dbt seed`, `dbt build` and dbt tests succeed without `dbt_packages/`
  - Tests: `components/transform/tests/test_dbt_build.py::test_marts_match_contract` - `dev.app_poll_outcome` has every contract column and type
- [X] T014 [US2] Add `README.md` to `components/transform`, scan, publish `D-Dedenbach/poli-transform` and pin it
  - Tests: `tests/workspace/test_publish.py::test_fresh_clone_passes[transform]` - the pinned `rev`, cloned from GitHub into an empty directory, passes `uv sync` and its tests

### API

- [X] T015 [P] [US2] Create `components/api` with `backend/__init__.py`, `backend/run_api.py` and its own `pyproject.toml`; write characterization tests before changing code. First commit names the source commit and paths
  - Tests: `components/api/tests/api/test_polls.py::test_order_and_pagination` - order by `meeting_date` desc then `poll_id` desc, default limit 20, `limit` above 100 rejected, `skip` applied
  - Tests: `components/api/tests/api/test_polls.py::test_empty_result` - returns `[]`
  - Tests: `components/api/tests/api/test_votes.py::test_known_broken_endpoint_unchanged` - still fails on the missing `raw_app.app_votes`
- [X] T016 [US2] In `components/api/backend/run_api.py`, open `POLI_DB_PATH` read-only; fail if unset or missing
  - Tests: `components/api/tests/api/test_config.py::test_fails_when_unset_or_missing` - startup error and no file created
  - Tests: `components/api/tests/api/test_config.py::test_opens_read_only` - writes through the API connection fail
- [X] T017 [US2] Add `components/api/contracts/polls-api.toml` and `contracts/consumed/marts.toml`; build the test fixture from the consumed contract
  - Tests: `components/api/tests/api/test_contracts.py::test_response_matches_polls_api_contract` - response fields and types match
- [X] T018 [US2] Add `README.md` to `components/api`, scan, publish `D-Dedenbach/poli-api` and pin it
  - Tests: `tests/workspace/test_publish.py::test_fresh_clone_passes[api]` - the pinned `rev`, cloned from GitHub into an empty directory, passes `uv sync` and its tests

### Webapp

- [X] T019 [P] [US2] Create `components/webapp` with `webapp/`, `rxconfig.py`, `assets/` and its own `pyproject.toml`; write characterization tests before changing code. First commit names the source commit and paths
  - Tests: `components/webapp/tests/test_state.py::test_load_polls_parses_response` - JSON strings are decoded and numbers converted
  - Tests: `components/webapp/tests/test_state.py::test_load_polls_reports_error` - a failed request sets `error_message` and clears `is_loading`
  - Tests: `components/webapp/tests/test_app.py::test_app_imports` - the Reflex app imports
- [X] T020 [US2] In `components/webapp/webapp/states/poll_outcome_state.py`, read `POLI_API_URL` (default `http://localhost:5000`); add `contracts/consumed/polls-api.toml`
  - Tests: `components/webapp/tests/test_config.py::test_api_url_default_and_override` - both URLs are used for the request
  - Tests: `components/webapp/tests/test_contracts.py::test_loader_needs_only_contract_fields` - a payload built only from the consumed contract loads
- [X] T021 [US2] Add `README.md` to `components/webapp`, scan, publish `D-Dedenbach/poli-webapp` and pin it
  - Tests: `tests/workspace/test_publish.py::test_fresh_clone_passes[webapp]` - the pinned `rev`, cloned from GitHub into an empty directory, passes `uv sync` and its tests

**Checkpoint**: each component passes its tests alone. The original code is still in `poli`.

---

## Phase 5: User Story 3 - Coordinate the Whole Project (P2)

**Goal**: assemble, verify and understand the whole system from the root.

**Independent test**: `uv run python scripts/workspace.py check` and `check --db` exit 0 on a fresh `sync`.

- [X] T022 [US3] Add `check` to `scripts/workspace.py`: all components present, clean and at the pinned `rev`; consumer contracts compatible; all lock files resolve the same DuckDB version
  - Tests: `tests/workspace/test_check.py::test_reports_missing_dirty_or_unpinned` - each state is reported per component
  - Tests: `tests/workspace/test_check.py::test_reports_duckdb_version_mismatch` - differing lock versions fail
- [X] T023 [US3] Make `check` run each component's `test` command and report every failure
  - Tests: `tests/workspace/test_check.py::test_collects_all_failures_and_exits_1` - later checks still run after a failure; exit code 1
- [X] T024 [US3] Add the end-to-end step to `check`, with fixtures in `tests/workspace/fixtures/`: temporary `data.duckdb` with `raw`/`pdf` rows, `dbt seed` and `dbt build`, start the API, compare the response with `polls-api`, parse it with the web app's loader
  - Tests: `tests/workspace/test_e2e.py::test_raw_to_webapp_on_fixture` - a fixture poll arrives in the web app loader
- [X] T025 [US3] Add `check --db`: compare contracts with `data/data.duckdb` opened read-only
  - Tests: `tests/workspace/test_check_db.py::test_reports_drift_without_writing` - a missing column is reported and the database is unchanged
- [X] T026 [US3] Before removing anything, rebuild with `components/transform` on a copy of `data/verify/baseline/data.duckdb` (never the live database), serve it with `components/api` and compare with the baseline from T003
  - Tests: `tests/workspace/test_baseline.py::test_parity_with_baseline` - same polls (vote list order ignored) and same `raw` and `pdf` row counts
- [X] T027 [US3] Cut over the root after user confirmation and only when T022-T026 pass: `git rm` the moved code (including `conftest.py` and `rxconfig.py`) and reduce `pyproject.toml` and `uv.lock` to `duckdb==1.5.2`, plus `pytest` for development. `test_capture_leaves_source_db_unchanged` is skipped once `backend/` is gone. Commit together with T028 and T029
  - Tests: `tests/workspace/test_inventory.py::test_moved_paths_absent_from_root` - no tracked root file has a component destination, apart from the root's own project files

**Checkpoint**: the code is cut over. Rollback is reverting the cutover commit (T027-T029).

---

## Phase 6: Polish

- [X] T028 [P] Update `README.md`: component locations, setup order, required and optional components per task, version selection through `components.toml`, verification, and the contract change process. Part of the T027 cutover commit
  - Tests: N/A - documentation
- [X] T029 [P] Update `ARCHITECTURE.md`: mermaid diagram, component table, commands and decisions for the split layout. Part of the T027 cutover commit
  - Tests: N/A - documentation
- [X] T030 Run `specs/002-split-component-repositories/quickstart.md`, timing a clean setup against 15 minutes, and record the result there
  - Tests: N/A - documentation only (records a manual run); automated parts are covered by T004-T027

---

## Dependencies & Execution Order

```text
T001 → T002 → T003 → US1 (T004-T006) → T007 → ingestion (T008-T011)
                                             → transform (T012-T014)
                                             → api       (T015-T018)
                                             → webapp    (T019-T021)
all four published → US3 (T022 → T027) → T028-T030
```

- US2 depends on US1 for the manifest and contract rules. US3 depends on US2.
- The four components do not depend on each other: consumers test against their own contract copies.
- T011, T014, T018 and T021 need `gh auth login` and the user's confirmation. They edit `components.toml`, so run them one at a time.
- Rollback before T027: discard the component clone or repository; `poli` is unchanged.
- T027, T028 and T029 are committed together as one cutover commit, so documentation changes with the code.

## Parallel Opportunities

- **US1**: T004 alongside T005 and T006 (T006 follows T005; same file).
- **US2**: T012, T015 and T019 together; then each component's chain independently, also alongside ingestion.
- **US3**: none; T022-T025 edit the same script.
- **Polish**: T028 and T029.

```text
T012 [transform] | T015 [api] | T019 [webapp]
```

## Implementation Strategy

1. **MVP**: T001-T006. Boundaries, manifest and compatibility checks exist and are reviewable, with no code moved.
2. **First extraction**: T007-T011. Ingestion proves the pattern, including history and publication; review before continuing.
3. **Remaining components**: T012-T021.
4. **Coordinate and cut over**: T022-T027.
5. **Finish**: T028-T030.

SC-006 (contributor survey) is checked manually after the split and has no task.
