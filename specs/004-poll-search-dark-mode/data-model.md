# Data Model

No tables, dbt models or stored data change. The database is read only.

## Source

`dev.app_poll_outcome` (view; 2,584 rows, inspected 2026-12-30). Columns newly used:

| Column | DuckDB type | Use |
|--------|-------------|-----|
| `case_title` | VARCHAR | searched only, not returned (no nulls, up to 872 characters) |

Already used: `case_title_short` (also searched), `adopted` (`Vedtaget` 1,224, `Forkastet` 1,360; filter), `meeting_date` TIMESTAMPTZ and `poll_id` BIGINT (order and continuation).

The poll outcome fields returned by the API are unchanged from [feature 003](../003-web-framework-decision/data-model.md).

## List request

| Value | Page address | API parameter | Rules |
|-------|--------------|---------------|-------|
| Search text | `q` | `q` | at most 200 characters, longer text from the page address is cut to 200; only spaces counts as empty |
| Outcome | `udfald` = `vedtaget` or `forkastet` | `outcome` = `Vedtaget` or `Forkastet` | anything else in the page address means "Alle" |
| Last poll shown | not in the address | `before_date`, `before_id` | both or neither; copied unchanged from the last card |

## Theme choice

Browser storage key `poli-theme`, value `light` or `dark`. Missing, unreadable or other values mean `light`.
