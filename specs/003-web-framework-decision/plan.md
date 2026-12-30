# Implementation Plan: Web Framework Decision and Web Page Foundation

**Branch**: `003-web-framework-decision` | **Date**: 2026-12-27 | **Spec**: [spec.md](spec.md)

**Status**: Approved. The owner accepted the architecture diagram and decision D5 on 2026-12-27.

## Summary

Replace the Reflex web app with a server-rendered Python app (FastAPI, Jinja2, Tailwind with daisyUI, ECharts), approved by the owner on 2026-12-27 ([research.md](research.md)). It has an empty start page, a left navigation pane and the latest poll outcomes as cards. The API gains `GET /v2/polls/latest` with structured vote lists, so the web app does no data decoding.

## Technical Context

**Language/Version**: Python 3.12; a little JavaScript for the charts

**Primary Dependencies**: web: FastAPI, Uvicorn, Jinja2, httpx, tzdata; `pytailwindcss` (development); vendored daisyUI 5.8.3 and ECharts 6.1.0. API: unchanged

**Storage**: none in the web app; API reads `data/data.duckdb` read-only

**Testing**: pytest with FastAPI `TestClient`, the API replaced by canned responses

**Target Platform**: Linux server; current desktop and phone browsers

**Project Type**: web application (API and web components, each its own repository)

**Performance Goals**: cards visible within 3 s (SC-005)

**Constraints**: hosting up to about 100 DKK/month; Danish only; no Node; no data transformation in the web app

**Scale/Scope**: 2 pages, 20 cards, 1 new endpoint

## Constitution Check

| Principle / rule | Before design | After design |
|------------------|---------------|--------------|
| I Data-centric, II Incremental loading | Not affected | Not affected |
| III Transformation separation | Pass | Pass: API only converts stored JSON text to lists; no business logic |
| IV Test-first | Planned | Pass: tests below; task-to-test approval at `/speckit-tasks` |
| V Documentation first | Planned | Pass: OpenAPI models, READMEs, owner guide, `ARCHITECTURE.md`, diagram below (accepted 2026-12-27) |
| Technology stack | **Needs amendment** | First implementation task: Reflex → Jinja2, Tailwind/daisyUI, ECharts (version 1.6.0) |
| Database rules | Pass | Pass: inspected read-only; mappings in [data-model.md](data-model.md) |
| Simplest solution | Pass | Pass: htmx left out until needed |

## Architecture

```mermaid
flowchart LR
    B(["Browser"])

    subgraph web["components/webapp"]
        OLD["Reflex app"]:::removed
        R["main.py<br/>routes /, /afstemninger"]:::new
        C["api_client.py"]:::new
        T["templates/<br/>base, pages, poll_card"]:::new
        S["static/<br/>app.css, echarts, poll_charts.js"]:::new
    end

    subgraph api["components/api"]
        V1["GET /polls/latest"]:::removed
        V2["GET /v2/polls/latest"]:::new
    end

    DB[("data/data.duckdb<br/>dev.app_poll_outcome")]:::existing

    B -->|page request| R
    R --> C -->|HTTP JSON| V2
    R --> T -->|complete HTML| B
    S -->|CSS and scripts| B
    V2 -->|cursor per request| DB
    OLD -.-> V1 -.-> DB

    classDef existing fill:#e5e7eb,stroke:#6b7280,color:#111
    classDef new fill:#bbf7d0,stroke:#15803d,color:#111
    classDef removed fill:#fecaca,stroke:#b91c1c,color:#111,stroke-dasharray:5 5
```

Grey: existing and unchanged. Green: new. Red dashed: existing, removed after acceptance.

## Architecture Decisions

| # | Decision | Why | Upside | Downside |
|---|----------|-----|--------|----------|
| D1 | Server-rendered Python with Jinja2 | Easiest for the owner to change; findable pages | One language, complete HTML, testable with pytest | Weaker component reuse; rich interaction needs JavaScript |
| D2 | New `/v2/polls/latest`, remove old after acceptance | Web app must not decode data (FR-015) | Old page stays usable for comparison; typed contract | Two endpoints for a while |
| D3 | ECharts, vendored; one file `poll_charts.js` | Donuts, tooltips, later statistics pages | No external requests; JavaScript in one place | About 1 MB before compression (gzip is enabled); manual updates |
| D4 | Tailwind standalone via `pytailwindcss`; built `app.css` is committed | No Node; the server needs only Python | Simple deployment | Must rebuild after changing classes; noisy diffs of the built file |
| D5 | **Pages are rendered completely on the server**, including poll data | Findable and fast (KPI-6, KPI-7) | Content works without scripts, apart from the rings | No custom loading indicator: the browser's own shows while waiting (at most 5 s). Accepted by the owner; FR-013 updated to match |
| D6 | Fresh API call on every page view, no cache | New data shows on the next visit (FR-021, FR-022) | Nothing to invalidate | Each view costs a query; add a short cache if traffic requires |
| D7 | Replace Reflex code in the same repository | One web app (FR-018) | History keeps the old version | Old and new cannot run from one checkout (use a git worktree) |

## Design Notes

- **Charts**: the template puts each poll's numbers and slices into a `data-` attribute; `poll_charts.js` draws them. The result disc and outer ring start at `180 - 180 × for_against_proportionality` degrees, keeping "for" centred on the left. A null value draws no result chart.
- **Formatting allowed in the web app**: Danish date text and the neutral fallback colour.
- **Extending cards** (FR-012): one template per card; later collapsed and expanded content goes inside it.
- **Adding a page** (FR-008): a template, a route and one entry in the navigation list.
- **Known limit**: the running API blocks writes to the database file, so a data update means stopping the API, loading and starting it. This is unchanged by this feature.

## Planned Tests

| Area | File | Validates |
|------|------|-----------|
| API | `components/api/tests/api/test_polls_v2.py` | fields match contract, lists not strings, null lists become `[]`, order and limits, generic error |
| Web | `components/webapp/tests/test_pages.py` | start page, navigation and active link, 404 |
| Web | `components/webapp/tests/test_poll_cards.py` | card elements and order, numbers as delivered, date form, no quotes, empty and error states |
| Web | `components/webapp/tests/test_contracts.py` (rewrite) | web app needs only contract fields |

Ring drawing, tooltips and phone layout are checked by hand ([quickstart.md](quickstart.md)); pytest does not run a browser.

## Project Structure

### Documentation

```text
specs/003-web-framework-decision/
├── spec.md, plan.md, research.md, data-model.md, quickstart.md
├── contracts/            # polls-api.toml (v2), web-ui.md
└── tasks.md              # created by /speckit-tasks
```

### Source code

```text
components/api/                      # poli-api
├── backend/run_api.py               # add v2 endpoint and response models
├── contracts/polls-api.toml         # 2.0
└── tests/

components/webapp/                   # poli-webapp; Reflex files removed
├── webapp/
│   ├── main.py                      # routes, navigation list
│   ├── api_client.py
│   ├── formatting.py
│   ├── templates/{base.html, pages/, components/poll_card.html}
│   ├── styles/app.css               # Tailwind input
│   └── static/{css/app.css, js/poll_charts.js, vendor/}
├── contracts/consumed/polls-api.toml
├── docs/owner-guide.md
└── tests/

(root)
├── components.toml                  # new pinned revisions
├── pyproject.toml                   # drop reflex
├── .specify/memory/constitution.md  # amendment
└── ARCHITECTURE.md, README.md
```

**Structure Decision**: keep the existing component repositories. Changes are committed in each component, then pinned in `components.toml`.

## Delivery Order

1. Constitution amendment.
2. API v2 endpoint and contract, together with the web contract (major versions must match for `workspace.py check`).
3. New web app.
4. Owner compares and accepts.
5. Remove the old endpoint and the `reflex` dependency; update documents and pins.

## Complexity Tracking

No violations to justify.
