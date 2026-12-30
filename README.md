# Danish Politician Votes

Poli is coordinated from this root repository and implemented as four sibling component repositories under `components/`.

| Component | Purpose | Repository |
|---|---|---|
| ingestion | Load OData and PDF data | `D-Dedenbach/poli-ingestion` |
| transform | dbt transformations and classification | `D-Dedenbach/poli-transform` |
| api | Read-only FastAPI service | `D-Dedenbach/poli-api` |
| webapp | Public web application | `D-Dedenbach/poli-webapp` |

## Setup

```bash
uv run python scripts/workspace.py sync
uv run python scripts/workspace.py env
for c in ingestion transform api webapp; do (cd components/$c && uv sync); done
```

`components.toml` selects the compatible component revisions. The shared database remains at `data/data.duckdb`; it is never deleted or overwritten.

## Run the application

Stop the API before ingestion or dbt writes. Start the API and webapp in separate terminals:

```bash
cd components/api
POLI_DB_PATH=$PWD/../../data/data.duckdb uv run uvicorn backend.run_api:app --port 5000

cd components/webapp
POLI_API_URL=http://localhost:5000 uv run uvicorn webapp.main:app --port 3000
```

Open `http://localhost:3000/`.

## Verification

```bash
uv run pytest tests/workspace
uv run python scripts/workspace.py check
uv run python scripts/workspace.py check --db
```

## Component changes

1. Make changes inside `components/<name>`.
2. Run that component's test command.
3. Commit and push the component.
4. Run `uv run python scripts/workspace.py pin <name>`.
5. Commit the updated `components.toml` in the root repository.

Provider contracts are in `components/<provider>/contracts/`; consumer copies are in `components/<consumer>/contracts/consumed/`.
