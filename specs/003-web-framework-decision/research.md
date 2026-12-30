# Research and Framework Decision Record

**Date**: 2026-12-27 | **Spec**: [spec.md](spec.md) | **Status**: **A approved by the owner on 2026-12-27** (FR-002), after viewing a throwaway visual sample

## 1. Framework decision

### Candidates

| Key | Candidate | Version checked |
|-----|-----------|-----------------|
| A | **Server-rendered Python**: FastAPI + Jinja2 templates + htmx, Tailwind + daisyUI, ECharts | FastAPI (in use), Jinja2 3.1.6, htmx 2.0.11, Tailwind 4.3.5, daisyUI 5.8.3, ECharts 6.1.0 |
| B | **Reflex** (stay) | 0.12.1 (installed) |
| C | **SvelteKit** | 3.7.0 with Svelte 5.63.0 |

Screened out: **Next.js** and **Nuxt** (need more JavaScript than the learning budget allows for no extra benefit here), **Astro** (similar cost to SvelteKit, weaker for interactive pages), **Streamlit / Dash / NiceGUI** (dashboard tools, poor fit for findable content pages), **FastHTML** (young, 0.x, HTML written as Python instead of the HTML the owner knows).

### Assessment

Ratings are judgments. Learning hours are estimates, not measurements.

| Criterion | A: Jinja + htmx | B: Reflex | C: SvelteKit |
|-----------|-----------------|-----------|--------------|
| KPI-1 Modern look (Must) | Strong: daisyUI ready-made components | Strong: built-in Radix components | Strong: shadcn-svelte and others |
| KPI-2 Owner can change (Must) | **Strong**: HTML, CSS and Python, all already known. About 10–15 h | Good: Python only, but own concepts (State, Vars, `rx.foreach`, `rx.cond`); errors can surface in generated JavaScript. About 15–25 h | Borderline: needs JavaScript/TypeScript and Node tooling. About 25–40 h |
| KPI-3 Versatility (Must) | Good: any page type; filtering, search, sort via htmx; charts via ECharts. Weak only for app-like interfaces, which are not expected | Strong | Strong |
| KPI-4 Presentation only (Must) | Passes | Passes (the current code breaks it, but Reflex does not force that) | Passes |
| KPI-5 Phone and desktop | Strong | Good | Strong |
| KPI-6 Findable pages | **Strong**: full content in the delivered HTML | **Weak**: built with server rendering off (`ssr: false` in the generated config); data held in state is not in the delivered page | Strong: server rendering by default |
| KPI-7 Speed | Strong: little JavaScript | Adequate: React bundle, then data over a WebSocket | Strong |
| KPI-8 Cheap and simple | **Strong**: one Python process, no Node, no per-visitor state | Adequate: stateful backend, WebSocket proxying, JavaScript build step | Good: a Node process to run next to the Python API |
| KPI-9 Longevity | Strong: long-established parts, small surface | Adequate: pre-1.0, with breaking changes in 0.12 | Strong, though recent major versions required migrations |
| KPI-10 Verifiable changes | **Strong**: `pytest` reads the HTML directly | Adequate: rendered content needs browser tests | Good: needs new test tools |

All three fit the 100 DKK/month limit: a small virtual server starts around 6–7 EUR/month.

### Recommendation: A, server-rendered Python

**Why**: the spec says ease of change decides between candidates that meet every Must, and A uses only what the owner already knows. It also leads on the three criteria that matter most for a public site (KPI-6, 7, 8).

**Upsides**
- What the owner edits is ordinary HTML with a few template tags.
- Pages arrive complete: search engines and slow phones see the content.
- One language and one test tool across the whole project.
- New data shows on the next visit, so FR-021 and FR-022 are met without any rebuild or later migration.

**Downsides**
- Reuse is through template macros, weaker than a component system.
- Rich in-page behaviour needs hand-written JavaScript; charts need a little JavaScript configuration once.
- htmx interactions ask the server for each change.
- The front-end libraries are copied into the repository and updated by hand.
- If app-like features (accounts, custom dashboards) are wanted later, this choice should be revisited.

**Migration cost**: one page with one card type and two charts. The API changes in section 3 are needed whichever candidate is chosen.

### When another choice would be right
- **B (Reflex)**: if avoiding any migration matters more than search visibility, and you prefer writing Python to HTML.
- **C (SvelteKit)**: if you want to learn JavaScript and expect the site to become highly interactive.

## 2. Data findings (read-only checks of `data/data.duckdb`)

- `dev.app_poll_outcome`: 2,584 polls, 2020-10-22 to 2026-02-26, no duplicate `poll_id`.
- `adopted`: only `Vedtaget` / `Forkastet`. No NULLs in the fields shown on a card.
- Vote slices: "For" always precedes "Imod"; party sums equal the poll totals in every poll; no slice lacks a colour.
- `for_against_proportionality` would be NULL for a poll with no for/against votes; none exists today.
- `int_poll_votes` uses an inner join to `party_display`, so a party missing from that list would be silently left out. Not changed by this feature.

## 3. API shape (needed for KPI-4 with any candidate)

**Decision**: add `GET /v2/polls/latest` returning vote breakdowns as real lists; remove `GET /polls/latest` when the old web app is retired.

**Why**: today the lists are text containing JSON, so the web page has to decode them (FR-015, FR-016).

**Upsides**: the old page keeps working for side-by-side comparison; the new contract is typed and documented.

**Downsides**: two endpoints exist for a short time.

**Alternative rejected**: changing the existing endpoint in place breaks the old page before the new one is accepted.

The existing endpoint shares one DuckDB connection between requests. The new endpoint will use a cursor per request, because a public site serves visitors at the same time.

## 4. Implementation choices

| Topic | Decision | Rationale | Alternatives considered |
|-------|----------|-----------|-------------------------|
| CSS build | Tailwind standalone binary through `pytailwindcss` (0.4.2), pinned with `TAILWINDCSS_VERSION=v4.3.5`; daisyUI 5.8.3 as vendored `.mjs` files | No Node; installed with `uv` like everything else | Browser CDN build (not for production); Node toolchain |
| Charts | ECharts 6.1.0, vendored | Donuts, tooltips on touch, later statistics pages | Hand-written SVG (much code for tooltips and future charts) |
| htmx | Not added until a page needs partial updates | This feature has no interaction that needs it | Adding it unused; lazy-loading cards (leaves them out of the delivered page) |
| Old web app | Replaced in the same component repository; old version stays in git history | FR-018; no second repository to maintain | New repository |

## Sources

- [Reflex 0.12 upgrade notes](https://reflex.dev/docs/changelog/upgrading/upgrading-to-0-12/) and [self-hosting](https://reflex.dev/docs/hosting/self-hosting/)
- [SvelteKit page options](https://svelte.dev/docs/kit/page-options)
- [daisyUI without Node](https://daisyui.com/docs/install/standalone/)
- Versions and licences: npm and PyPI registries
