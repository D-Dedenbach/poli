# Danish Politician Votes — Architecture

The application is split into sibling component repositories coordinated by this root repository.

## Component diagram

```mermaid
flowchart TD
    ODA["Folketinget OData API"] --> ING["components/ingestion"]
    PDF["Folketinget PDF files"] --> ING
    ING --> RAW[("data/data.duckdb<br/>raw + pdf")]
    RAW --> TRA["components/transform/dbt"]
    TRA --> DEV[("data/data.duckdb<br/>dev marts")]
    DEV --> API["components/api<br/>FastAPI"]
    API --> WEB["components/webapp<br/>FastAPI + Jinja2"]
    BROWSER["Browser<br/>htmx + ECharts"] <--> WEB
```

## Components

| Component | Path | Responsibility |
|---|---|---|
| ingestion | `components/ingestion` | dlt OData and PDF ingestion |
| transform | `components/transform` | dbt transformations and classification |
| api | `components/api` | Read-only FastAPI service |
| webapp | `components/webapp` | FastAPI/Jinja2 presentation |

The root retains specs, coordination scripts, `components.toml`, `data/` and workspace tests. `components.toml` pins each component at a full commit SHA. Interface contracts are copied between providers and consumers and checked by `scripts/workspace.py`.

## Data flow

1. Ingestion writes raw OData and PDF records to `data/data.duckdb`.
2. dbt reads raw data and builds staging, intermediary and app models.
3. The API reads app marts read-only. Poll list search, outcome filtering and
   stable continuation happen in its DuckDB query.
4. The webapp calls the API and performs no database access or data
   transformations. It renders full pages and htmx card fragments.
5. The browser adds older card fragments, stores the theme choice locally and
   draws charts only near the visible screen. Playwright browser tests cover
   those client behaviours in Firefox.

The database is shared and must never be deleted or overwritten. Stop the API before dbt or ingestion writes.

## Running

```bash
uv run python scripts/workspace.py sync
uv run python scripts/workspace.py env

# Terminal 1
cd components/api
POLI_DB_PATH=$PWD/../../data/data.duckdb uv run uvicorn backend.run_api:app --port 5000

# Terminal 2
cd components/webapp
POLI_API_URL=http://localhost:5000 uv run uvicorn webapp.main:app --port 3000
```

## Verification

```bash
uv run pytest tests/workspace
uv run python scripts/workspace.py check
uv run python scripts/workspace.py check --db
```
