---

description: "Tasks for poll search, outcome filter, infinite scroll and dark theme"
---

# Tasks: Poll Search, Outcome Filter and Dark Theme

**Input**: Design documents from `/specs/004-poll-search-dark-mode/`

**Prerequisites**: [plan.md](plan.md), [spec.md](spec.md), [research.md](research.md), [data-model.md](data-model.md), [contracts/](contracts/)

**Test plan approved**: 2026-12-30 (with Playwright browser tests)

**Tests**: Every task lists its planned tests as a `Tests:` sub-bullet. Tests are written first and must fail before the implementation. A task is done only when all of its tests pass.

## Rules for every task

- Paths are relative to the repository root. Each component under `components/` is its own Git repository.
- Run Python with `uv run`, from the component's directory. Never delete or write `data/data.duckdb`.
- Test files: `tests/...` in the `Tests:` lines is relative to the component named in the task.
- Python browser tests live in `components/webapp/tests/browser/` and use the fixtures from T004.
- After changing templates or `webapp/styles/app.css`, rebuild the CSS from `components/webapp`:
  `TAILWINDCSS_VERSION=v4.3.5 uv run tailwindcss -i webapp/styles/app.css -o webapp/static/css/app.css --minify`
- User-facing text is Danish and exactly as in [contracts/web-ui.md](contracts/web-ui.md).
- The web app never searches, filters, sorts or otherwise transforms poll data.

## Phase 1: Setup

- [X] T001 Create branch `004-poll-search-dark-mode` from `master` in the repository root, `components/transform`, `components/api` and `components/webapp`
  - Tests: N/A - Git only
- [X] T002 Amend `.specify/memory/constitution.md` 1.6.0 → 1.7.0: under Technology Stack add htmx to the web application and Playwright (development only, browser tests of the web application); under Principle IV state that `uv run pytest tests` from `components/webapp` includes the browser tests and needs `uv run playwright install firefox`; update the sync impact report, version and amendment date
  - Tests: N/A - documentation
- [X] T003 [P] Vendor htmx 2.x as `components/webapp/webapp/static/vendor/htmx.min.js` with its licence as `htmx-LICENSE`, and load it with `defer` and `static_url` in `components/webapp/webapp/templates/base.html`
  - Tests: `tests/test_assets.py::test_htmx_served` - the file is served and the page loads it
- [X] T004 Add Playwright as a dev dependency (`uv add --dev playwright`, then `uv run playwright install firefox`) in `components/webapp`; create `tests/browser/conftest.py` that serves the real web app on a free port in a thread, replaces the API call with an in-memory fake of at least 60 polls (records the requests; can be told to fail), and opens headless Firefox pages with a chosen width and colour preference; a missing browser must fail the tests, not skip them; add the install command to `components/webapp/README.md`
  - Tests: `tests/browser/test_smoke.py::test_charts_render_in_firefox` - both rings of the first card are drawn as SVG

## Phase 2: Foundational

- [X] T005 Move the `marts` contract to 1.1 by adding `case_title = "VARCHAR"` under `[tables.app_poll_outcome]` in `components/transform/contracts/marts.toml` and `components/api/contracts/consumed/marts.toml`; add the column `case_title` (not null, with values that differ from `case_title_short`) to the fixture in `components/api/tests/conftest.py`. No dbt model changes
  - Tests: `components/transform` `tests/test_dbt_build.py::test_seed_build_and_test_on_fixture` - extend it so every contract column exists in the built `dev.app_poll_outcome`; `components/api` `tests/api/test_contracts.py::test_fixture_has_consumed_columns` - the API test table has every consumed column

## Phase 3: User Story 1 - Browse older polls by scrolling (P1) 🎯 MVP

**Goal**: older polls load while scrolling, down to the oldest one.

**Independent Test**: scroll past the 20th card; older cards appear in date order with charts until the end message.

- [X] T006 [US1] Add optional `before_date` (ISO 8601 with offset) and `before_id` to `GET /v2/polls/latest` in `components/api/backend/run_api.py`: return only polls sorting after that pair in `meeting_date DESC, poll_id DESC`; 422 if only one is given; describe them in the OpenAPI metadata. Copy [contracts/polls-api.toml](contracts/polls-api.toml) (version 2.1) to `components/api/contracts/polls-api.toml` and `components/webapp/contracts/consumed/polls-api.toml`
  - Tests: `tests/api/test_polls_v2.py::test_before_continues_after_poll` - order and ties on the same date; `::test_new_poll_does_not_repeat` - a newer poll added between two loads repeats nothing; `::test_before_needs_both` - 422; `::test_order_and_limits` - requests without the parameters behave as before
- [X] T007 [US1] Give `fetch_latest_polls` in `components/webapp/webapp/api_client.py` optional `before_date` and `before_id` arguments, sent URL-encoded and unchanged, with `limit=20`
  - Tests: `tests/test_api_client.py::test_passes_continuation` - exact values reach the request (the `+` in the offset survives); `::test_failure_or_timeout_raises` - still passes
- [X] T008 [US1] Add `GET /afstemninger/kort` to `components/webapp/webapp/main.py` and `webapp/templates/components/poll_list.html` (cards plus what follows them, used by both routes): with 20 cards a marker with `hx-get` carrying the last card's `meeting_date` and `poll_id`, triggered one screen before it is visible, replacing itself and showing `Henter flere…`; otherwise the end message; on API error status 503 with the message and a `Prøv igen` button repeating the request. Use `poll_list.html` in `webapp/templates/pages/latest_polls.html`; keep the existing full-page 503 and empty states
  - Tests: `tests/test_pages.py::test_full_page_has_loading_marker` - a full page of 20 ends with a marker carrying the last card's values; `::test_fragment_returns_only_cards` - no page frame in the fragment; `::test_end_message` - fewer than 20 shows the end message and no marker; `::test_fragment_error_state` - 503 with `Prøv igen`
- [X] T009 [US1] Create `components/webapp/webapp/static/js/poll_list.js`, loaded in `base.html`: let htmx swap 503 responses; when the web server cannot be reached show the same message and `Prøv igen` button at the end of the list; keep cards already shown
  - Tests: `tests/browser/test_scroll.py::test_retry_after_api_error` - message shown, cards kept, `Prøv igen` loads the next cards; `::test_retry_when_server_unreachable` - the same with the web server stopped and restarted
- [X] T010 [US1] Change `components/webapp/webapp/static/js/poll_charts.js` to use an `IntersectionObserver`: draw a card's charts when it is about one screen away, dispose of them when further off, also for cards inserted by htmx; keep the chart boxes' fixed height; then scroll to about 500 cards on the real data and record load time and stutter in [quickstart.md](quickstart.md) (SC-004, SC-007)
  - Tests: `tests/browser/test_scroll.py::test_scroll_loads_older_cards_with_charts` - to the end message, no repeated card; `::test_only_near_cards_are_drawn` - the number of drawn charts stays limited

**Checkpoint**: scrolling works on real data.

## Phase 4: User Story 2 - Search polls (P2)

**Goal**: typed words find polls in the whole history.

**Independent Test**: search a word from a poll that is not among the 20 latest.

- [X] T011 [US2] Create `components/webapp/webapp/templates/components/filters.html` between heading and cards in `latest_polls.html`: search field (name `q`, placeholder `Søg i afstemninger…`, max 200) and radio group `udfald` styled as buttons `Alle`, `Vedtaget`, `Forkastet` (shared with User Story 3), one row wrapping on narrow windows, as in the [planning demo](../003-web-framework-decision/reference/planning-demo.html); pass `q` and `udfald` from the address in `main.py` (unknown `udfald` means `Alle`; `q` is cut to its first 200 characters). No behaviour yet
  - Tests: `tests/test_search.py::test_controls_have_names` - field and buttons have readable names; `::test_controls_filled_from_address` - `q` and `udfald` set the controls; `::test_unknown_udfald_means_alle` - another value selects `Alle`; `::test_long_search_is_cut` - 201 characters or more give 200, without an error
- [X] T012 [US2] Owner approves the control row with real data at 1280 px and 360 px in their Firefox; list every difference from the demo
  - Tests: N/A - owner approval
- [X] T013 [P] [US2] Add optional `q` (at most 200 characters) to `components/api/backend/run_api.py`: every space-separated word must occur, ignoring case, in `case_title_short` or `case_title` (`contains(lower(...), lower(?))`, bound parameters); blank means no search; combine with `before_*`; describe it in the OpenAPI metadata
  - Tests: `tests/api/test_polls_v2.py::test_search_matches_either_title` - a word in only one of the titles matches; `::test_search_needs_every_word_any_order` - all words required, order free; `::test_search_ignores_case_danish` - æ, ø, å match in either case; `::test_search_special_characters_literal` - `%`, `_`, quotes, `<` are plain text; `::test_blank_search_ignored` - spaces only returns everything; `::test_search_too_long_422` - over 200 characters is rejected
- [X] T014 [US2] Connect the search field: add `q` to `api_client.py` and both routes; `hx-get="/afstemninger/kort"` 300 ms after typing stops, replacing the result list; `hx-sync` so a new request aborts unfinished ones, including scroll loads; `HX-Replace-Url` with the page address; loading marker keeps `q`; message `Ingen afstemninger matcher din søgning.`; all typed text escaped. Without a search, keep `Der er ingen afstemninger at vise.`
  - Tests: `tests/test_search.py::test_fragment_sets_replace_url` - header holds the matching page address; `::test_no_match_message` - empty search result shows it; `::test_next_marker_keeps_search` - scrolling keeps `q`; `::test_user_text_escaped` - typed markup is not rendered; `tests/test_api_client.py::test_passes_search` - `q` reaches the request unchanged; `tests/browser/test_search.py::test_typing_updates_results` - cards change after typing stops; `::test_clearing_restores_latest` - emptying shows the latest polls; `::test_only_latest_search_shown` - a slow earlier answer never replaces a newer one

**Checkpoint**: search works with scrolling.

## Phase 5: User Story 3 - Filter by outcome (P2)

**Goal**: limit the list to `Vedtaget` or `Forkastet`.

**Independent Test**: choose `Forkastet`; every card, also after scrolling, is `Forkastet`.

- [X] T015 [P] [US3] Add optional `outcome` (`Vedtaget` or `Forkastet`, else 422) on column `adopted` to `components/api/backend/run_api.py`, combined with `q` and `before_*`; describe it in the OpenAPI metadata
  - Tests: `tests/api/test_polls_v2.py::test_outcome_filter` - only the chosen outcome is returned; `::test_outcome_combines_with_search_and_before` - all three limits apply together; `::test_unknown_outcome_422` - another value is rejected
- [X] T016 [US3] Connect the outcome buttons in `filters.html`, `main.py` and `api_client.py`: map `udfald=vedtaget|forkastet` to `outcome`; request at once; keep the choice in the address and loading marker; use the no-match message when filtered. Then time search and each choice on the real data and record the results in [quickstart.md](quickstart.md) (under 1 s, SC-003)
  - Tests: `tests/test_search.py::test_outcome_passed_and_kept` - the choice reaches the API and the loading marker; `tests/browser/test_search.py::test_outcome_filters_also_after_scroll` - every card has the chosen outcome; `::test_reload_keeps_search_and_outcome` - same controls and results after reload

**Checkpoint**: search and filter combine.

## Phase 6: User Story 4 - Dark theme (P3)

**Goal**: a remembered dark theme, light on first visit.

**Independent Test**: switch on, reload; still dark and readable.

- [X] T017 [US4] Add the `Mørkt tema` switch at the bottom of the side pane in `components/webapp/webapp/templates/base.html`, a short inline script in `<head>` that applies `localStorage` key `poli-theme` (`light`/`dark`, anything else or an error means light), and `webapp/static/js/theme.js` that stores the choice and dispatches a theme-change event
  - Tests: `tests/test_pages.py::test_theme_switch_on_every_page` - the named switch is in the side pane; `tests/browser/test_theme.py::test_light_first_even_if_browser_dark` - first visit is light; `::test_choice_survives_reload_without_flash` - dark is set before the page is drawn; `::test_switch_works_without_storage` - switching works when storage is blocked
- [X] T018 [US4] Enable daisyUI's `dark` theme in `components/webapp/webapp/styles/app.css` without following the browser preference, make the poll card styles work in both themes, and redraw drawn charts on theme change in `poll_charts.js` with count labels mixed towards white in dark; ring segments keep party colours. Leave navigation and control styling to T020
  - Tests: `tests/test_assets.py::test_dark_theme_built` - the built CSS has the dark theme; `tests/browser/test_theme.py::test_charts_redrawn_with_light_labels_in_dark` - labels change colour when the theme is switched
- [X] T019 [US4] Owner approves one card with real data in both themes in their Firefox, including very dark and white party colours
  - Tests: N/A - owner approval
- [X] T020 [US4] After T019, make the side pane, narrow-window menu, search field, outcome buttons and messages work in both themes in `components/webapp/webapp/styles/app.css` and the templates
  - Tests: `tests/browser/test_theme.py::test_controls_and_messages_follow_theme` - their colours differ between light and dark and text contrasts with its background

**Checkpoint**: all four stories work.

## Phase 7: Polish & Cross-Cutting Concerns

- [X] T021 [P] Update `components/api/README.md`, `components/webapp/README.md`, `components/webapp/docs/owner-guide.md` (how htmx attributes, theme and browser tests work) and `ARCHITECTURE.md`
  - Tests: N/A - documentation
- [X] T022 Run every check in [quickstart.md](quickstart.md) at 1280 px and 360 px in both themes, in the owner's Firefox with a temporary profile; compare screenshots with the demo and list every difference
  - Tests: `tests/browser/test_layout.py::test_controls_reachable_by_keyboard` - search, buttons, switch and retry can be focused and used; `::test_no_horizontal_scroll_at_360` - nothing wider than the window in either theme; all suites in quickstart.md pass, including `components/ingestion` `tests/pipeline` and `dbt test`
- [X] T023 Commit in each changed component, ask the owner before pushing, pin with `uv run python scripts/workspace.py pin <name>` and commit `components.toml` in the root
  - Tests: root `tests/workspace/test_e2e.py::test_raw_to_webapp_on_fixture` - the components work together; `tests/workspace/test_contracts.py::test_reports_every_incompatibility` - contract version rules hold; all of `uv run pytest tests/workspace` and `uv run python scripts/workspace.py check` pass

## Dependencies & Execution Order

- Setup (T001–T004) → T005 → US1 → US2 → US3 → US4 → Polish.
- T002 comes before T003 and T004.
- US2 and US3 need US1's fragment route; US3 needs US2's control row (T011). US4 needs only US1.
- T012 must be approved before T014 and T016. T019 must be approved before T020.
- Tasks editing `run_api.py`, `main.py` or `poll_charts.js` run one after another.

### Parallel Opportunities

- T003 can run alongside T005 (different components).
- US1: none; run in order.
- US2: T013 (`api`) alongside T011 (`webapp`).
- US3: T015 (`api`) alongside T014 (`webapp`).
- US4: none; T017 → T018 → T019 → T020.
- Polish: T021 alongside T022.

## Implementation Strategy

**MVP**: T001–T010 (scrolling through all polls). Stop and check on real data, then add search, filter and dark theme one story at a time.
