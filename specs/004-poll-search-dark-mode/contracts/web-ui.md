# Web Page Contract

Adds to [feature 003's contract](../../003-web-framework-decision/contracts/web-ui.md).

## Addresses

| Path | Returns |
|------|---------|
| `/afstemninger?q=&udfald=` | Full page with the controls filled in and the first 20 matches |
| `/afstemninger/kort?q=&udfald=&before_date=&before_id=` | HTML fragment: up to 20 cards and what follows them |

A fragment without `before_date`/`before_id` replaces the result list, and its `HX-Replace-Url` header gives the matching page address. A fragment with them is appended.

Both addresses cut `q` to its first 200 characters before calling the API.

## What follows the cards

| Situation | Content |
|-----------|---------|
| 20 cards received | Loading marker that requests the next fragment when it nears the screen; shows `Henter flere…` |
| Fewer than 20, or none after earlier cards | `Der er ikke flere afstemninger.` |
| No match for a search or outcome | `Ingen afstemninger matcher din søgning.` |
| No polls at all, unfiltered | `Der er ingen afstemninger at vise.` |
| API error (status 503) | `Afstemningerne kan ikke hentes lige nu.` and a `Prøv igen` button repeating the request |
| Web server unreachable | Same message and button, shown by the page itself |

The full page keeps feature 003's 503 state, with the controls shown.

## Controls

| Control | Behaviour |
|---------|-----------|
| Search field, `Søg i afstemninger…`, at most 200 characters | Requests 300 ms after typing stops |
| `Alle`, `Vedtaget`, `Forkastet` | Radio group styled as buttons; requests at once |
| `Mørkt tema` switch, bottom of the side pane | Changes the theme at once and stores it |

A new search or outcome cancels any unfinished request, including a scroll load.
