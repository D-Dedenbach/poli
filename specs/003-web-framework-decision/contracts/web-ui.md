# Web Page Contract

## Addresses

| Path | Page | Content |
|------|------|---------|
| `/` | Start | Site frame only |
| `/afstemninger` | Seneste afstemninger | 20 latest poll cards |

## Site frame (every page)

- `<html lang="da">`, one `<title>` per page: `Poli`, `Seneste afstemninger – Poli`, `Siden blev ikke fundet – Poli`.
- Left navigation pane; on narrow screens closed by default and opened with a menu button.
- The link to the current page has `aria-current="page"`.

## Poll card

Follows "Poll Card Structure" in [spec.md](../spec.md). One `article` per poll with `data-poll-id`. The badges, date, title and all centre numbers are text in the delivered HTML; only the rings are drawn in the browser.

| Value | Display |
|-------|---------|
| Date | Danish, Europe/Copenhagen, e.g. `26. februar 2026 kl. 11.20` |
| Outcome badge | `Vedtaget` green, `Forkastet` red, other grey; no quotes |
| Segment tooltip | `PARTY : votes` |

## States of `/afstemninger`

| Situation | Status | Text |
|-----------|--------|------|
| Polls received | 200 | cards |
| Empty list | 200 | `Der er ingen afstemninger at vise.` |
| API error, unreachable or no answer within 5 s | 503 | `Afstemningerne kan ikke hentes lige nu. Prøv igen senere.` |

Unknown paths show a Danish 404 page inside the site frame.
