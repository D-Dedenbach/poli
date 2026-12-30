# Data Model

No tables, dbt models or stored data change. The database is read only.

## Source

`dev.app_poll_outcome` (view; 2,584 rows, 2020-10-22 to 2026-02-26 when inspected on 2026-12-27). Vote breakdowns are built in `int_poll_votes` with colours from the `party_display` seed.

## Poll outcome

Order: `meeting_date DESC, poll_id DESC`.

| API field | Type | Source column (DuckDB type) | Card use |
|-----------|------|-----------------------------|----------|
| `poll_id` | integer | `poll_id` (BIGINT) | card identity |
| `poll_type` | string | `poll_type` | blue badge |
| `meeting_date` | ISO 8601 with offset | `meeting_date` (TIMESTAMPTZ) | title row |
| `adopted` | string | `adopted` (VARCHAR) | outcome badge |
| `case_title_short` | string | `case_title_short` | title row |
| `case_category` | string | `case_category` | grey badge |
| `total_for_votes` | integer | `total_for_votes` (HUGEINT) | result centre, disc |
| `total_against_votes` | integer | `total_against_votes` (HUGEINT) | result centre, disc |
| `total_abstain_votes` | integer | `total_abstain_votes` (HUGEINT) | "STEMTE BLANKT" |
| `total_absent_votes` | integer | `total_absent_votes` (HUGEINT) | absence centre |
| `for_against_proportionality` | number or null | `for_against_proportionality` (DOUBLE) | chart rotation only |
| `for_against_votes` | list of slices | `for_against_votes` (JSON) | outer ring |
| `absent_votes` | list of slices | `absent_votes` (JSON) | absence ring |

`total_for_against_array` is not sent: it only repeats the two totals with colours, and the colours of for and against are part of the web design.

## Party vote slice

| Field | Type | Meaning |
|-------|------|---------|
| `party_abbr` | string | Party abbreviation |
| `vote_type` | `For`, `Imod` or `Fravær` | Side |
| `votes` | integer | Number of members |
| `fill` | string or null | Party colour; the web page uses neutral grey when null |

Rules:
- The API keeps the delivered order. All `For` slices come before `Imod`.
- A null source list is sent as `[]`.
- A party may appear under both `For` and `Imod`.

## Navigation entry

Defined in the web app, not in the database: `label` (Danish) and `path`. One entry: "Seneste afstemninger" → `/afstemninger`.
