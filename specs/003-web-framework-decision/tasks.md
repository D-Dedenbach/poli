---
description: "Tasks for the web framework decision and web page foundation"
---

# Tasks: Web Framework Decision and Web Page Foundation

**Input**: [spec.md](spec.md), [plan.md](plan.md), [research.md](research.md), [data-model.md](data-model.md), [contracts/](contracts/), [quickstart.md](quickstart.md)

**Test plan approved**: 2026-12-27

**Tests**: A task is done only when all of its tests pass. Write the tests first and see them fail.

**Story 1 (the decision)** is complete: [research.md](research.md) is the decision record and the owner approved option A on 2026-12-27.

**Conventions**: Paths are relative to the repository root. `components/api` and `components/webapp` are separate Git repositories; run their `uv` and test commands inside them. Never delete or write to `data/data.duckdb`. Do not push without the owner's permission.

## Phase 1: Setup

- [X] T001 Create branch `003-web-framework-decision` in the root repository, `components/api` and `components/webapp`
  - Tests: N/A - Git setup only
- [X] T002 Amend `.specify/memory/constitution.md` to version 1.6.0: replace "Reflex for the frontend web application" with "FastAPI with Jinja2 templates, Tailwind CSS with daisyUI, and Apache ECharts for the web application"; update the Sync Impact Report
  - Tests: N/A - document only

## Phase 2: Foundational

**Blocks all user story tasks below.**

- [X] T003 Replace Reflex in `components/webapp` with an empty FastAPI app
  - `uv remove reflex`; `uv add fastapi uvicorn jinja2 tzdata`
  - Delete `rxconfig.py`, `webapp/webapp.py`, `webapp/webapp_utils.py`, `webapp/components/`, `webapp/states/`, `tests/test_state.py`, `tests/test_config.py`; `git mv assets/favicon.ico webapp/static/favicon.ico`; remove `.web/` and `.states/` from `.gitignore`
  - Create `webapp/main.py` (`app = FastAPI(docs_url=None, redoc_url=None)`, `/static` mount, `GZipMiddleware`, Jinja2 templates, `GET /`) and `webapp/templates/base.html` (`<html lang="da">`, title block with default "Poli", viewport meta, content block)
  - Tests: `components/webapp/tests/test_app.py::test_app_serves_base_page` - `GET /` returns 200 HTML with `lang="da"`
- [X] T004 Add front-end assets and the CSS build in `components/webapp`
  - In `webapp/static/vendor/`: `echarts.min.js` 6.1.0 (jsDelivr `echarts@6.1.0/dist/`) with its LICENSE and NOTICE; `daisyui.mjs` and `daisyui-theme.mjs` from the daisyUI 5.8.3 GitHub release with its LICENSE
  - `uv add --dev pytailwindcss==0.4.2`
  - Create `webapp/styles/app.css`: `@import "tailwindcss" source(none); @source "../templates"; @source "../static/js"; @plugin "../static/vendor/daisyui.mjs";`
  - Build and commit `webapp/static/css/app.css`: `TAILWINDCSS_VERSION=v4.3.5 uv run tailwindcss -i webapp/styles/app.css -o webapp/static/css/app.css --minify`
  - Link the stylesheet, favicon and ECharts (`defer`) in `base.html`
  - Tests: `components/webapp/tests/test_assets.py::test_static_assets_served` - ECharts is served gzip-compressed; `app.css` is served and contains `--color-base-100`; `base.html` output links both

## Phase 3: User Story 2 - Latest Poll Outcomes (P1) 🎯 MVP

**Goal**: `/afstemninger` shows the 20 latest polls as cards with the current card structure.

**Independent test**: Open `/afstemninger` and compare with [the current cards](reference/current-poll-cards.png) and the API response.

- [X] T005 [P] [US2] Add `GET /v2/polls/latest` in `components/api/backend/run_api.py` and contract 2.0
  - Copy `specs/003-web-framework-decision/contracts/polls-api.toml` to `components/api/contracts/polls-api.toml`
  - Pydantic response models: `VoteSlice` (`party_abbr: str`; `vote_type`: `For`, `Imod` or `Fravær`; `votes: int`; `fill`: "string or null") and `PollOutcome` with the fields in [data-model.md](data-model.md) (`meeting_date` "ISO 8601 with offset"; `for_against_proportionality` "number or null")
  - Source `dev.app_poll_outcome`, ordered `meeting_date DESC, poll_id DESC`; `skip` "int >= 0, default 0", `limit` "1..100, default 20"; use `conn.cursor()` per request
  - Convert `for_against_votes` and `absent_votes` from JSON text to lists, keeping order; "A null source list is sent as `[]`"
  - Errors: 500 "with a generic message (no database details)", log the cause; add an OpenAPI description; document the endpoint in `components/api/README.md`
  - Leave `GET /polls/latest` unchanged; extend the fixture rows in `components/api/tests/conftest.py`
  - Tests in `components/api/tests/api/test_polls_v2.py`: `test_returns_lists` - vote breakdowns are lists in delivered order, not text; `test_null_lists_are_empty` - null lists give `[]`, null proportionality stays null; `test_order_and_limits` - newest first, invalid `skip`/`limit` give 422; `test_error_is_generic` - database failure gives 500 without details
  - Tests: `components/api/tests/api/test_contracts.py::test_response_matches_contract` - response and slice keys equal the 2.0 contract
- [X] T006 [P] [US2] Create the API client in `components/webapp/webapp/api_client.py` and update the consumed contract
  - Copy `specs/003-web-framework-decision/contracts/polls-api.toml` to `components/webapp/contracts/consumed/polls-api.toml` (`workspace.py check` fails while a component is uncommitted or unpinned, so it is expected to pass only after T017)
  - `get_api_url()` reads `POLI_API_URL`, default `http://localhost:5000`; `fetch_latest_polls()` calls `/v2/polls/latest` with a 5 s timeout and raises `ApiError` on timeout, connection error, non-200 or invalid JSON
  - Define `CARD_FIELDS` and `SLICE_FIELDS`, the fields the page uses
  - Tests in `components/webapp/tests/test_api_client.py` (stub the transport): `test_url_default_and_override`; `test_returns_polls_unchanged` - data is not altered; `test_failure_or_timeout_raises` - each failure gives `ApiError`, timeout is 5 s
  - Tests: `components/webapp/tests/test_contracts.py::test_consumed_contract_matches_card_fields` - contract fields equal `CARD_FIELDS` and `SLICE_FIELDS`
- [X] T007 [P] [US2] Create display formatting in `components/webapp/webapp/formatting.py`
  - `format_meeting_date`: Europe/Copenhagen, Danish month names, e.g. `26. februar 2026 kl. 11.20`, independent of the system locale
  - `result_start_angle(p)`: `180 - 180 * p`; `None` when `p` is null
  - `party_colour(fill)`: `fill`, or neutral `#808080` when null
  - Tests in `components/webapp/tests/test_formatting.py`: `test_danish_date_in_copenhagen_time` (UTC input, summer and winter); `test_start_angle` (0, 0.5, 1, null); `test_missing_colour_is_grey`
- [X] T008 [US2] Add `GET /afstemninger` with `components/webapp/webapp/templates/pages/latest_polls.html` and `templates/components/poll_card.html`
  - Title "Seneste afstemninger – Poli"; heading "Seneste afstemninger"; single column; one `article` with `data-poll-id` per poll, in API order; fetch on every request, no cache
  - Badge row: case category (grey), poll type (blue), outcome: `Vedtaget` green, `Forkastet` red, other grey, no quotes
  - Title row: formatted date, then short case title (wraps)
  - Chart row: two equal columns (stacked on narrow screens). Left centre: "RESULTAT", for (green) ":" against (red), "STEMTE BLANKT", blank count; dark text when there is no disc. Right centre: "RESULTAT", absent total
  - Empty list: `Der er ingen afstemninger at vise.`; `ApiError`: status 503 and `Afstemningerne kan ikke hentes lige nu. Prøv igen senere.`
  - Write Tailwind class names in full and rebuild `app.css`
  - Tests in `components/webapp/tests/test_poll_cards.py`: `test_card_elements_in_order`; `test_numbers_as_delivered`; `test_outcome_badge` - colour and no quotes for all three cases; `test_keeps_api_order` - 20 cards in the given order; `test_fetches_on_every_view`; `test_empty_state`; `test_api_error_state`; `test_card_styles_built` - `app.css` contains the card and badge classes
- [X] T009 [US2] Draw the rings in `components/webapp/webapp/static/js/poll_charts.js`
  - In `poll_card.html`, put totals, start angle and slices (name, votes, colour) in `data-chart` attributes using Jinja `tojson`; load the script (`defer`) from `base.html`
  - SVG renderer. Left: disc radius 0–66 % (for `#243E26`, against `#7F3333`, no tooltip) and ring 67–75 % with count labels in party colour, both from the start angle, counter-clockwise; no result chart when the angle is null
  - Right: ring 60–75 % from 90°, counter-clockwise, no labels; zero absent shows an empty ring
  - All party segments have a dark outline; tooltip `PARTY : votes`; resize with the container. Do not position the chart container absolutely (ECharts overrides it and the chart collapses)
  - Tests in `components/webapp/tests/test_poll_cards.py`: `test_chart_data_matches_api` - includes the same party on both sides and a null colour; `test_chart_script_loaded` - script is served and referenced

**Checkpoint**: Cards work with real data.

## Phase 4: User Story 3 - Navigation and Start Page (P2)

**Goal**: An empty start page and a left navigation pane on every page.

**Independent test**: Open `/`, follow the link to the polls, and open and close the pane on a narrow screen.

- [X] T010 [US3] Add the navigation pane in `components/webapp/webapp/templates/base.html`
  - Navigation list in `webapp/main.py` with one entry: "Seneste afstemninger" → `/afstemninger`
  - daisyUI drawer, open on large screens; on narrow screens closed, with a menu button labelled "Menu"; current page link has `aria-current="page"`; rebuild `app.css`
  - Tests in `components/webapp/tests/test_pages.py`: `test_single_nav_link_on_every_page`; `test_active_link_marked` - only on `/afstemninger`
- [X] T011 [US3] Add `components/webapp/webapp/templates/pages/start.html` and `pages/404.html`
  - `/` shows the site frame with no content; unknown paths return status 404 and `Siden blev ikke fundet.` inside the frame; rebuild `app.css`
  - Titles: "Poli" for `/`, "Siden blev ikke fundet – Poli" for unknown paths
  - Tests in `components/webapp/tests/test_pages.py`: `test_start_page_has_only_frame`; `test_unknown_path_is_danish_404`; `test_one_title_per_page` - start, polls and 404 pages each have their own title

## Phase 5: User Story 4 - Owner Guide (P2)

**Goal**: The owner can make routine changes alone.

**Independent test**: Follow only the guide to add a page with a link and to change card text.

- [X] T012 [US4] Write `components/webapp/docs/owner-guide.md` (English) and rewrite `components/webapp/README.md`
  - Cover: run API and web app, add a page, add a navigation link, change a card, rebuild styles, run tests
  - Cover updating the data: stop the API (it blocks database writes), run ingestion and `dbt`, start the API again; new data shows on the next visit
  - Tests: N/A - documentation; tried by the owner in T014

## Phase 6: Acceptance and Cleanup

- [X] T013 Run manual checks 1–8 in `specs/003-web-framework-decision/quickstart.md` with real data
  - Desktop and 360 px, ring appearance, tooltips by pointer and tap, cards visible within 3 s. Use a temporary browser (`uv run --no-project --with playwright`, browsers in `/tmp`) and remove it afterwards
  - Tests: N/A - visual behaviour
- [X] T014 Owner review, following `specs/003-web-framework-decision/quickstart.md` (accepted "for now" on 2026-12-30; quality gap followed up in T018)
  - Compare with the old page, try the guide (under 1 hour), confirm the look is modern. **Stop until the owner accepts**
  - Tests: N/A - owner acceptance
- [X] T015 Remove `GET /polls/latest` from `components/api/backend/run_api.py` (only after T014)
  - Remove its tests in `tests/api/test_polls.py`; update `README.md`; leave `/votes/{actor_id}` unchanged
  - Tests: `components/api/tests/api/test_polls_v2.py::test_v1_endpoint_removed` - `GET /polls/latest` returns 404
- [X] T016 Retire the old Reflex app in the root repository and update `ARCHITECTURE.md` and `README.md` (the files and the Reflex dependency were already removed by the feature 002 cutover; only the documents needed changes)
  - `git rm -r webapp rxconfig.py assets`; `uv remove reflex` (root `pyproject.toml`)
  - Diagram, web app and API rows; run commands point at `components/api` and `components/webapp`
  - Note in `ARCHITECTURE.md` that the other pre-split copies in the root (such as `backend/` and `dbt/`) await a separate cleanup; do not delete them here
  - Tests: N/A - removal and documents, covered by the T017 run
- [X] T017 Run all checks, commit the components and pin them in `components.toml`
  - Stop the API before `dbt test`. Commit in `components/api` and `components/webapp`. Ask the owner for permission to push, then `git push -u origin 003-web-framework-decision` in both (pinning needs pushed commits). Then `uv run python scripts/workspace.py pin api` and `pin webapp`, and commit the root repository
  - Tests: `uv run pytest tests/api` (api), `uv run pytest tests` (webapp), `uv run pytest tests/pipeline` (ingestion), `uv run dbt test` (`components/transform/dbt`), `uv run pytest tests/workspace` and `uv run python scripts/workspace.py check` (root) - all pass

- [X] T018 Investigate why the built pages look worse than the HTML demo shown during feature planning (owner request at T014)
  - Compare the [demo](reference/planning-demo.html) ([desktop](reference/planning-demo-desktop.png), [phone](reference/planning-demo-phone.png)) and the built pages side by side, explain the causes, and propose changes for the owner to decide on
  - Tests: N/A - investigation
  - Result: same libraries, so not a framework limit. The demo was never recorded as the visual target; the build followed the old Reflex page. The demo also had invented short titles and out-of-scope search, filter and dark theme
- [X] T019 Apply the demo's styling as listed under "Visual Requirements" in `spec.md`
  - Owner approves one card with real data before the change is committed
  - Tests: `components/webapp/tests/test_formatting.py` (date without time), `tests/test_poll_cards.py` (badges)

## Dependencies & Execution Order

```text
T001 → T002 → T003 → T004
T004 → { T005, T006, T007 } → T008 → T009
T004 → T010 → T011
T009 + T011 → T012 → T013 → T014 → T015 → T016 → T017 → T018
```

- Story 2 and story 3 are independently testable; both edit `base.html`, `main.py` and `app.css`, so do those edits one at a time.
- Story 4 describes the finished pages, so it comes after stories 2 and 3.

**Parallel opportunity**: T005, T006 and T007 touch different files and can run together.

## Implementation Strategy

1. **MVP**: T001–T009, the poll page in the new framework. Check it before continuing.
2. **Site frame and guide**: T010–T012.
3. **Accept, then clean up**: T013–T017. The old endpoint stays until the owner accepts.
