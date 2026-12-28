# Quickstart: Validating the Split

Prerequisites: `uv`, `git`, Python 3.12, and for publication an authenticated `gh`. Commands run from the root repository.

## 1. Set up

```bash
uv sync
uv run python scripts/workspace.py sync
uv run python scripts/workspace.py env
for c in ingestion transform api webapp; do (cd components/$c && uv sync); done
```

Expected: four components at their pinned commits, in under 15 minutes.

Validation result: on 2026-12-28, the existing component environments completed setup in 1 second; a true clean clone was not timed separately.

## 2. One component alone

In an empty directory, clone only one component, `uv sync`, and run its test command from [components-manifest.md](contracts/components-manifest.md). Repeat for all four. Expected: all pass with no sibling present and no access to `data/data.duckdb`.

## 3. Whole project

```bash
uv run python scripts/workspace.py check
uv run python scripts/workspace.py check --db
```

Expected: exit 0 for both.

## 4. Incompatibility is detected

```bash
uv run pytest tests/workspace
```

Expected: pass. The tests apply a removed column, a changed type, a renamed API field, a major bump and a DuckDB version mismatch to temporary copies, and assert that `check` reports each one.

## 5. Behaviour preserved

Work on a copy, never the original:

```bash
mkdir -p data/verify && cp data/data.duckdb data/verify/data.duckdb
cd components/transform/dbt
POLI_DB_PATH=$PWD/../../../data/verify/data.duckdb uv run dbt build
```

Then start the API against the copy and compare `GET /polls/latest?limit=100` with the baseline captured before migration. Expected: identical, and `raw`/`pdf` row counts match the baseline.

## 6. Run the application

```bash
cd components/api && uv run --env-file ../../.env uvicorn backend.run_api:app --port 5000
cd components/webapp && uv run --env-file ../../.env uvicorn webapp.main:app --host 0.0.0.0 --port 8000
```

Expected: poll cards at http://localhost:8000/.

## 7. Traceability

Every file in `git ls-tree -r --name-only pre-split` has a destination row in the [inventory](data-model.md#component-inventory).
