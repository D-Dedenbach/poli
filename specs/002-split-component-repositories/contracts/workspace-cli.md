# `scripts/workspace.py`

Run from the root repository with `uv run python scripts/workspace.py <command>`. Uses the standard library and `duckdb` (for `check --db` and fixtures). dbt, the API and the web app loader run through `uv run` inside their component.

| Command | Behaviour | Fails when |
|---------|-----------|------------|
| `sync [NAME...]` | Clones missing components and checks out the pinned `rev`. | A component has uncommitted changes; it is left untouched. |
| `status` | Shows, per component: present, dirty, HEAD compared with the pin. | Never. |
| `env` | Writes `.env` with absolute `POLI_DB_PATH` and `POLI_PDF_CACHE_DIR`, plus `POLI_API_URL`. Keeps existing values. | |
| `check [--db]` | Runs the checks below and prints every failure. With `--db` also compares contracts with `data/data.duckdb`, opened read-only. | Any check fails (exit 1). |
| `pin NAME` | Writes the component's current HEAD to `components.toml`. | Uncommitted or unpushed changes. |

## Checks run by `check`

1. All components present, clean and at the pinned `rev`.
2. Every consumer contract is compatible with its provider ([rule](README.md#compatibility-rule)).
3. All component lock files resolve the same DuckDB version.
4. Each component's `test` command passes.
5. End to end on a temporary `data.duckdb`: load fixture `raw`/`pdf` rows, `dbt seed` and `dbt build`, start the API, compare `GET /polls/latest` with `polls-api`, and parse the response with the web app's loader.

The script never writes to, moves or deletes `data/data.duckdb`, and never discards local changes.
