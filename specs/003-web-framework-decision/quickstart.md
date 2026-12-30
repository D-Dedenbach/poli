# Quickstart: Validate the Feature

Contracts: [API](contracts/polls-api.toml), [pages](contracts/web-ui.md). Data: [data-model.md](data-model.md).

## Prerequisites

`uv`, both components synced (`uv sync` in `components/api` and `components/webapp`), and the existing `data/data.duckdb`.

## Run

```bash
# terminal 1, in components/api
POLI_DB_PATH=$(realpath ../../data/data.duckdb) uv run uvicorn backend.run_api:app --port 5000

# terminal 2, in components/webapp
POLI_API_URL=http://localhost:5000 uv run uvicorn webapp.main:app --port 3000 --reload

# terminal 3, in components/webapp, only while changing styles
TAILWINDCSS_VERSION=v4.3.5 uv run tailwindcss -i webapp/styles/app.css -o webapp/static/css/app.css --watch
```

## Automated checks

`workspace.py check` passes only once both components are committed, pushed and pinned.

```bash
(cd components/api && uv run pytest tests/api)
(cd components/webapp && uv run pytest tests)
(cd components/ingestion && uv run pytest tests/pipeline)
(cd components/transform/dbt && uv run dbt test)
uv run pytest tests/workspace
uv run python scripts/workspace.py check
```

## Manual checks

| # | Do | Expect |
|---|----|--------|
| 1 | Open `http://localhost:3000/` | Empty start page with left pane |
| 2 | Click "Seneste afstemninger" | 20 cards within 3 s, link marked active |
| 3 | Compare with the [current cards](reference/current-poll-cards.png) | Same elements in the same arrangement |
| 4 | `curl -s 'http://localhost:5000/v2/polls/latest?limit=3'` | Numbers match the first three cards |
| 5 | Point at or tap ring segments | `PARTY : votes` |
| 6 | Narrow the window to 360 px | Menu button; no sideways scrolling |
| 7 | `curl -s http://localhost:3000/afstemninger` | Poll titles are in the HTML |
| 8 | Stop the API and reload the page | Danish error message |
| 9 | Follow only the owner guide to add a page and link | Done in under 1 hour |

## Compare with the old page

Before `GET /polls/latest` is removed:

```bash
git -C components/webapp worktree add /tmp/poli-webapp-old 95d30ca34589478010c605dd4973c9b631612aa2
cd /tmp/poli-webapp-old && uv run reflex run --frontend-port 3001 --backend-port 8001
```

Remove it afterwards with `git -C components/webapp worktree remove --force /tmp/poli-webapp-old`.
