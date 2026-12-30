# Quickstart: validate the feature

## Start

```bash
cd components/api && POLI_DB_PATH=$(realpath ../../data/data.duckdb) uv run uvicorn backend.run_api:app --port 5000
cd components/webapp && POLI_API_URL=http://localhost:5000 uv run uvicorn webapp.main:app --port 3000
```

Open <http://localhost:3000/afstemninger> in Firefox.

## Automated checks

```bash
cd components/api && uv run pytest tests/api
cd components/webapp && uv run pytest tests
cd components/transform && uv run pytest tests
cd components/ingestion && uv run pytest tests/pipeline
uv run pytest tests/workspace && uv run python scripts/workspace.py check
cd components/transform/dbt && uv run dbt test   # stop the API first
```

## Manual checks

Check at 1280 px and 360 px, in both themes.

| # | Do | Expect |
|---|----|--------|
| 1 | Scroll past the 20th card | Older cards appear with charts, in date order |
| 2 | Search `miljøbeskyttelse` | Matches include polls whose card title lacks the word |
| 3 | Search `CO2 lagring` | Both words in every match, any order |
| 4 | Choose `Forkastet`, scroll | Only `Forkastet` cards |
| 5 | Reload, and open the address in a new window | Same search, choice and results |
| 6 | Search `zzzz` | No-match message |
| 7 | Scroll to the end of a small result | "No more polls" message |
| 8 | Stop the API, scroll or search; start it, press `Prøv igen` | Message, then results |
| 9 | With a dark-preferring browser, open in a new profile | Light page |
| 10 | Switch `Mørkt tema`, reload | Stays dark with no light flash; all text and segments readable |
| 11 | Scroll to about 500 cards | No noticeable stutter; only charts near the screen are drawn; theme switches in under 1 s |
| 12 | Use only the keyboard | Search, outcome buttons, theme switch and retry reachable and named |
| 13 | Time a search and each outcome choice, from the last key press or click to the new cards | Under 1 s (SC-003) |
| 14 | Open the address with more than 200 characters in `q` | Text cut to 200 and searched, no error |

## Measured on 2026-12-30

In the owner's Firefox 156.0.1 with 2,584 real polls:

- Search from the last input event to the replaced cards: 0.694 s.
- Outcome filter from click to updated cards: 0.509 s.
- Scrolled from 20 to 500 cards in 24 loads. Browser-event request time was
  about 0.403 s; no long tasks over 50 ms were reported, with no noticeable
  stutter.
- Theme switch: 0.237 s.

Contracts: [polls-api.toml](contracts/polls-api.toml), [web-ui.md](contracts/web-ui.md).
