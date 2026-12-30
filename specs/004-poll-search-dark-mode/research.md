# Research

Checked on 2026-12-30 against the current code and `data/data.duckdb` (read only).

## R1. Loading and updating cards: htmx

- **Decision**: add htmx 2.x as one vendored file. The server renders card fragments; htmx attributes request and insert them.
- **Rationale**: infinite scroll, typing delay, cancelling outdated requests and updating the address are built in and configured in HTML. Feature 003 assessed htmx and deferred it until a page needed partial updates.
- **Alternatives**: hand-written JavaScript (no new technology and no constitution amendment, but about 100 lines of request, cancel and error logic that the owner would have to maintain); full page reload per search plus "next page" links (no script, but does not meet FR-001 or FR-008).

## R2. Position in the list: continue after the last poll shown

- **Decision**: the API accepts `before_date` and `before_id` (the last card's values) and returns polls that sort after them.
- **Rationale**: a new poll cannot shift the list, so no card is shown twice (FR-002). Many polls share a date (2,584 polls on 226 dates), so the id is needed as well.
- **Alternatives**: `skip` (shifts when polls are added; kept only for existing users of the API); removing duplicates in the web page (data handling in the page).

## R3. Search: substring match in the API query

- **Decision**: split the text on spaces; each word must occur in `case_title_short` or `case_title`, compared in lower case with `contains`.
- **Rationale**: `lower` handles æ, ø and å; `contains` treats `%` and `_` as ordinary characters; 2,584 rows need no search index. A page of results took 0.31–0.37 s, filtered or not, within SC-003.
- **Alternatives**: DuckDB full-text search (extension and index to maintain, matches whole words only, so "fangst" would not find "CO2-fangst").
- `case_title` exists in the view but not in the `marts` contract, so the contract needs it (minor version).

## R4. 500 cards: draw charts only near the screen

- **Decision**: an `IntersectionObserver` draws a card's charts when it is about one screen away and disposes of them when it is further off. Card text stays in the page and chart boxes keep their fixed height, so nothing jumps.
- **Rationale**: 500 cards would otherwise hold 1,000 SVG charts (SC-007).
- **Alternatives**: removing whole cards (breaks find-in-page and scroll position); canvas rendering (still 1,000 charts, and canvas charts did not render for the owner in feature 003).
- Verify with 500 cards during implementation; this has not been measured yet.

## R5. Theme

- **Decision**: daisyUI's `light` and `dark` themes, chosen with `data-theme`. A few lines in `<head>` read the stored choice before the page is drawn; `light` is the default.
- **Rationale**: no flash of the wrong theme (User Story 4), nothing stored on the server.
- **Alternatives**: cookie read by the server (works without script, but adds server state to every page for one comfort setting).
- **Charts in dark**: ring segments keep the party colours and their light border. Some colours are too dark for text on a dark card (for example `#222222`), so count labels are mixed towards white in the dark theme. Live charts are redrawn when the theme changes. The owner judges the result at approval.

## R6. Testing browser behaviour: Playwright

- **Decision**: Playwright with Firefox as a development dependency of `webapp` (approved 2026-12-30).
- **Rationale**: scrolling, typing, retry, chart drawing and theme only happen in the browser; server-side tests did not catch the missing charts in feature 003.
- **Alternatives**: checking only served HTML and scripts plus manual checks (no new tool, but the behaviour stays untested).
- Its Firefox build is not the owner's, so manual checks in the owner's browser remain.
