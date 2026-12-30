# Implementation Plan: Poll Search, Outcome Filter and Dark Theme

**Branch**: `004-poll-search-dark-mode` | **Date**: 2026-12-30 | **Spec**: [spec.md](spec.md)

**Status**: Approved by the owner on 2026-12-30: architecture diagram and adding htmx

## Summary

The API gains optional search, outcome and continuation parameters. The web app renders card fragments that htmx inserts on search, filter and scroll. Charts are drawn only near the screen. A theme switch stores light or dark in the browser. Playwright (development only) tests the browser behaviour.

## Technical Context

**Language/Version**: Python 3.12; a little JavaScript for charts, theme and one error case

**Primary Dependencies**: FastAPI, Jinja2, Tailwind CSS/daisyUI, ECharts (all in use); htmx 2.x (new, vendored file)

**Storage**: DuckDB, read only; theme choice in browser storage

**Testing**: pytest in `api`, `webapp` and root; manual browser checks in [quickstart.md](quickstart.md) with a temporary browser profile

**Target Platform**: Linux; Firefox, 360 px and wider

**Project Type**: Web service and server-rendered web app in separate component repositories

**Performance Goals**: results and older polls within 1 s (SC-003, SC-004); smooth with 500 polls (SC-007)

**Constraints**: no data filtering or transformation in the web app; existing API requests unchanged

**Scale/Scope**: 2,584 polls, one user on one computer, one page changed

## Constitution Check

| Gate | Before research | After design |
|------|-----------------|--------------|
| Data-centric, incremental loading | Pass: no data written | Pass |
| Transformations stay in dbt | Pass | Pass: search and filter only select rows, in the API |
| Test first | Planned in `tasks.md`; owner approves the task-to-test overview | Same |
| Documentation first | API metadata, contracts, component READMEs, owner guide, `ARCHITECTURE.md` | Same |
| Technology stack | **Needs amendment**: htmx, Playwright | Constitution 1.6.0 → 1.7.0 for htmx and Playwright, task T002 (approved 2026-12-30) |
| Database rules | Pass: inspected read only, see [data-model.md](data-model.md) | Pass |
| Simplest solution | Pass | Pass: no search index, no new server state |

## Architecture

```mermaid
flowchart LR
    subgraph Browser
        CTRL["Search field and outcome buttons (new)"]
        HTMX["htmx (new)"]
        CHARTS["poll_charts.js (changed: draws only near the screen)"]
        THEME["Theme switch and stored choice (new)"]
        CTRL --> HTMX
        HTMX -- "new cards" --> CHARTS
        THEME -- "redraw" --> CHARTS
    end

    subgraph Webapp["components/webapp"]
        PAGE["GET /afstemninger (changed)"]
        FRAG["GET /afstemninger/kort (new)"]
        CLIENT["api_client.py (changed)"]
        PAGE --> CLIENT
        FRAG --> CLIENT
    end

    subgraph API["components/api"]
        EP["GET /v2/polls/latest (changed: q, outcome, before_date, before_id)"]
    end

    DB[("DuckDB: dev.app_poll_outcome (unchanged)")]

    HTMX -- "scroll, search, filter" --> FRAG
    FRAG -- "HTML cards" --> HTMX
    PAGE -- "first page" --> Browser
    CLIENT --> EP
    EP --> DB
```

## Decisions

| # | Decision | Why | Upsides | Downsides |
|---|----------|-----|---------|-----------|
| D1 | htmx for scroll, search and filter | Built-in behaviour configured in HTML, easier for the owner than request code | Little JavaScript; request cancelling and address updates included | One more library and a constitution amendment; its attributes must be learnt |
| D2 | Continue after the last poll (`before_date`, `before_id`) | New polls cannot shift the list | No repeats or gaps | Cannot jump to a page number |
| D3 | Same endpoint, optional parameters (contract 2.1) | Existing requests behave as before (FR-010) | No new version path | Two ways to page (`skip` and `before_*`) |
| D4 | Substring search in the query, no index | 2,584 rows; about 0.35 s | Nothing to build or maintain; finds parts of words | No ranking or spelling tolerance; slows as data grows |
| D5 | Draw charts only near the screen | 500 cards would mean 1,000 charts | Bounded memory; faster theme switch | A chart may appear a moment late in fast scrolling |
| D6 | Theme kept in browser storage, light by default | Owner's choice; no accounts | No server state, no flash | Not shared between browsers |
| D7 | Playwright browser tests, development only (approved 2026-12-30) | Scrolling, charts and theme only happen in the browser | Automated checks in Firefox | Slower tests, browser download, one more tool; its Firefox is not the owner's, so manual checks remain |

## Project Structure

```text
specs/004-poll-search-dark-mode/
├── plan.md, research.md, data-model.md, quickstart.md
├── contracts/   polls-api.toml, web-ui.md
└── tasks.md     (created by /speckit-tasks)

components/transform/
└── contracts/marts.toml                    1.1: adds case_title

components/api/
├── backend/run_api.py                      new query parameters
├── contracts/polls-api.toml                2.1
├── contracts/consumed/marts.toml           1.1
└── tests/                                  fixture gains case_title; test_polls_v2.py

components/webapp/
├── contracts/consumed/polls-api.toml       2.1
├── webapp/main.py, api_client.py
├── webapp/templates/base.html              theme, htmx
├── webapp/templates/pages/latest_polls.html
├── webapp/templates/components/            poll_card.html (unchanged), filter and result-list parts
├── webapp/static/js/poll_charts.js, poll_list.js, theme.js
├── webapp/static/vendor/htmx.min.js
├── webapp/styles/app.css
├── pyproject.toml, uv.lock                  Playwright dev dependency
└── tests/, tests/browser/

ARCHITECTURE.md, .specify/memory/constitution.md, components.toml
```

**Structure Decision**: keep the existing components; no new component.

## Risks

- SC-007 (500 polls) is not measured yet; measure it as soon as scrolling works, before polishing.
- Count labels in the dark theme need the owner's eye; approve one card in both themes before finishing.
- Feature 003 is merged into `master` (2026-12-30). Branch `004-poll-search-dark-mode` from it in the root, `transform`, `api` and `webapp`.
