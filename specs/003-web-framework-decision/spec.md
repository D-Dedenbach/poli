# Feature Specification: Web Framework Decision and Web Page Foundation

**Feature Branch**: `003-web-framework-decision`

**Created**: 2026-12-27

**Status**: Approved

**Input**: User description: "A fundamental decision on which web framework to use must be taken. Currently the only webpage is written in reflex. Consider whether this framework makes most sense or whether migrating now to something else makes more sense. The KPIs for the web page are as follows: 1. Modern look and feel for the user; 2. Creator (me, the owner of poli) can make changes despite not knowing modern web frameworks - I am prepared for a learning curve, but not too big of a learning curve; 3. The future webpage will have different kinds of pages like MP profiles, the already existing poll history, stats pages and others. The framework must be versatile. 4. Any data is delivered via API through the API layer. no data transformations in the web page. The web page shall only be responsible for the rendering and other pieces that only the web framework can do. End of KPIs. I suggest you review and add KPIs if necessary. No matter which framework is chosen, this feature must implement a basic, empty, modern starting page with a navigation pane in the left side. One link in the pane leading to the latest poll outcomes page. The latest poll outcomes page must be (re-) implemented in the framework of choice. Important to bring over the card-based structure (cards are supposed to be expandable in the future, contain more info in collapsed and even more in expanded state). Take note of the exact structure of the poll outcomes and re-implement that."

## Framework Evaluation Criteria

KPI-1 to KPI-4 come from the owner. KPI-5 to KPI-10 are proposed additions and apply once this spec is approved. The framework decision MUST assess every candidate against all of them.

| ID | Criterion | What a candidate must show | Priority |
|----|-----------|----------------------------|----------|
| KPI-1 | Modern look and feel | Consistent, contemporary design achievable without designing every element from scratch | Must |
| KPI-2 | Owner can make changes | The owner, knowing Python and basic HTML/CSS, can make routine changes after at most about 30 hours of learning | Must |
| KPI-3 | Versatility | Supports MP profiles, poll history, statistics pages with charts, and page types not yet known; visitors can filter, search, sort, and interact with charts, with the data itself prepared by the API (FR-015) | Must |
| KPI-4 | Presentation only | All data comes from the API; the web page does no data transformation | Must |
| KPI-5 | Phone and desktop | Every page is readable and usable on both | Should |
| KPI-6 | Addressable and findable pages | Each page, and later each MP or poll, has its own shareable address that search engines can index | Should |
| KPI-7 | Speed | Visitors see content quickly, including chart-heavy pages | Should |
| KPI-8 | Simple and cheap to run | Few moving parts to host and keep running; the whole public site can be hosted for at most about 100 DKK per month; no mandatory paid service | Should |
| KPI-9 | Longevity | Mature, actively maintained, well documented, widely used, and licensed compatibly with the project's licence | Should |
| KPI-10 | Verifiable changes | The owner can check automatically that a change did not break existing pages | Should |

A candidate that fails a "Must" criterion is rejected regardless of its other results. Between candidates that meet every "Must", ease of change for the owner (KPI-2) decides. The "Should" criteria separate candidates that are comparably easy to change; because the site will be public, KPI-6, KPI-7, and KPI-8 weigh most among them.

## Clarifications

### Session 2026-12-27

- Q: How interactive should future pages be for visitors? → A: Filtering, searching, sorting, and interactive charts; no visitor accounts, saved views, or custom dashboards.
- Q: How soon after new data is loaded must it appear on the public site? → A: Data is currently planned to update once a day; this might be upgraded later.
- Q: What is the most you would pay per month to host the public site? → A: Up to about 100 DKK per month.
- Q: Which language or languages should the public site use? → A: Danish only.
- Q: If two frameworks meet all must-have criteria, which quality should decide between them? → A: Ease of change for the owner (KPI-2).
- Q: Is a custom loading indicator required, or a complete page delivered by the server? → A: Complete page; the browser's own loading indicator is sufficient.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Decide on the Web Framework (Priority: P1)

As the owner of poli, I want a documented comparison of staying with the current framework versus migrating to another, so that I can make the decision once, before more pages are built on it.

**Why this priority**: Every later page depends on this choice, and only one page exists today, so changing is cheaper now than later.

**Independent Test**: Read the decision record and confirm that each candidate is assessed against KPI-1 to KPI-10, that upsides and downsides are stated, and that the owner has approved one choice.

**Acceptance Scenarios**:

1. **Given** the evaluation criteria, **When** the owner reads the decision record, **Then** the current framework and at least two alternatives are compared criterion by criterion.
2. **Given** the comparison, **When** a recommendation is made, **Then** it states why, what is gained, what is given up, and what migrating (if recommended) would involve.
3. **Given** a recommendation, **When** the owner has not yet approved it, **Then** no web page code is written for this feature.

---

### User Story 2 - See the Latest Poll Outcomes (Priority: P1)

As a visitor, I want to see the latest poll outcomes as a list of cards, so that I can quickly understand what was voted on and how the parties voted.

**Why this priority**: This is the only user-facing content today and must not be lost.

**Independent Test**: Open the latest poll outcomes page next to the reference screenshot and compare the cards element by element with the same data.

**Acceptance Scenarios**:

1. **Given** poll data is available, **When** the visitor opens the page, **Then** the latest 20 polls appear as one card each, newest first, in the order the data service delivers them.
2. **Given** a poll card, **When** the visitor reads it, **Then** it shows all elements in the Poll Card Structure below, in that order and arrangement.
3. **Given** a chart segment, **When** the visitor points at it (or taps it on a touch screen), **Then** the party and number of votes are shown.
4. **Given** the data service is unavailable, **When** the visitor opens the page, **Then** an understandable error message is shown instead of a blank page.

---

### User Story 3 - Navigate from a Starting Page (Priority: P2)

As a visitor, I want a starting page with a navigation pane on the left, so that I can find the poll outcomes now and other kinds of pages later.

**Why this priority**: It is the frame for all future pages, but the poll outcomes have value without it.

**Independent Test**: Open the site's root address, confirm an empty modern starting page with a left pane, and follow the link to the poll outcomes.

**Acceptance Scenarios**:

1. **Given** the site is running, **When** the visitor opens its root address, **Then** an empty starting page with a left navigation pane is shown.
2. **Given** the starting page, **When** the visitor selects the latest poll outcomes link, **Then** that page opens, the pane remains, and the link is marked as active.
3. **Given** a phone-sized screen, **When** the visitor opens any page, **Then** the pane can be opened and closed and does not cover the content while closed.

---

### User Story 4 - Change the Web Page as the Owner (Priority: P2)

As the owner, I want a short guide for the chosen framework, so that I can make routine changes myself.

**Why this priority**: This is how KPI-2 is proven rather than assumed.

**Independent Test**: The owner follows only the guide to add a new empty page with a navigation link, and to change the text on a poll card.

**Acceptance Scenarios**:

1. **Given** the guide, **When** the owner follows it, **Then** they can run the web page locally and see their changes.
2. **Given** the guide, **When** the owner adds a new page, **Then** it appears in the navigation pane without changes to existing pages' content.

### Poll Card Structure

Recorded from the current page (see [reference screenshot](reference/current-poll-cards.png)).

Page: a heading, then a single column of cards.

Each card, top to bottom:

1. **Badge row**, left to right:
   - Case category (neutral/grey)
   - Poll type (blue)
   - Outcome: "Vedtaget" (green), "Forkastet" (red), anything else (grey)
2. **Title row**: meeting date, then the short case title.
3. **Chart row**: two ring charts of equal width, side by side.

**Left chart – result**

- Inner filled disc split in two, sized by the share of for and against votes: dark green on the left (for), dark red on the right (against).
- Thin outer ring around the disc, one segment per party per side in that party's colour: parties voting for along the green part, parties voting against along the red part, in the order delivered.
- Each outer segment has its vote count beside it, in the party colour.
- Centre text, top to bottom: "RESULTAT"; for count (green) ":" against count (red); "STEMTE BLANKT"; blank-vote count.

**Right chart – absence**

- Ring with a large empty centre, one segment per party in the party's colour, sized by absent members, without count labels.
- Centre text: "RESULTAT", the total number absent, then "fraværende".

**Pointing at a segment** of the outer or absence ring shows "party abbreviation : votes".

### Visual Requirements

Added 2026-12-30 after the owner's review: the [planning demo](reference/planning-demo.html) ([desktop](reference/planning-demo-desktop.png), [phone](reference/planning-demo-phone.png)) is the visual target. The reference screenshot above defines only which data the cards show and how it is arranged.

- **Frame**: dark navigation pane with the name "Poli"; on narrow screens a top bar with "☰" and "Poli". The current page's link is visibly highlighted.
- **Cards**: white on a light grey page, soft shadow that grows on hover, no border, roomy padding, content up to 896 px wide.
- **Card text**: pale tinted badges; small grey date without time; large bold title, moving below the date when there is no room beside it.
- **Rings**: 288 px high, clean segments with a thin light separator; bright green and red centre numbers.
- **Theme**: light. Targets: Firefox on the owner's computer, 360 px and wider.
- **Not included**: the demo's search, outcome filter and dark theme (a later feature).

### Edge Cases

- No polls returned: the page says that there are no polls to show.
- Slow data service: the browser shows its loading indicator until the page arrives; after 5 seconds without data the page shows an error message.
- A poll with no for and no against votes: the card still appears, with an empty result chart.
- A poll with no absent members: the absence chart shows 0.
- The same party appears on both the for and against side (split vote): both segments are shown.
- A party has no defined colour: it is shown in a neutral colour.
- A white or very light party colour: the segment remains visible through its outline.
- Very small segments: vote counts stay readable or are available by pointing at the segment.
- Very long case titles: text wraps within the card.

## Requirements *(mandatory)*

### Functional Requirements

**Decision**

- **FR-001**: The feature MUST produce a decision record comparing the current framework with at least two alternatives against KPI-1 to KPI-10, with upsides and downsides for each.
- **FR-002**: The owner MUST approve the framework choice before any web page code is written.
- **FR-003**: If the choice adds or replaces a technology, the project constitution MUST be amended.

**Starting page and navigation**

- **FR-004**: The site MUST have a starting page, empty of content apart from the site frame.
- **FR-005**: Every page MUST show a navigation pane on the left, collapsible on small screens.
- **FR-006**: The pane MUST contain one content link, to the latest poll outcomes, and MUST mark the current page.
- **FR-007**: The starting page and the poll outcomes page MUST each have their own address.
- **FR-008**: Adding a further page later MUST NOT require restructuring existing pages.

**Latest poll outcomes**

- **FR-009**: The page MUST show the 20 latest polls as cards following the Poll Card Structure.
- **FR-010**: The meeting date MUST be shown in a readable date and time form, not as a raw timestamp.
- **FR-011**: The outcome badge MUST show the word without surrounding quotation marks.
- **FR-012**: The card MUST be a self-contained unit that can later receive a richer collapsed state and an expanded state without rebuilding the page.
- **FR-013**: The page MUST show empty and error states. It is delivered complete, so the browser's own loading indicator is sufficient; an error MUST be shown if the data service does not answer within 5 seconds.
- **FR-023**: All text visitors see MUST be in Danish only, with dates in Danish form. No language switching is needed.

**Presentation boundary (KPI-4)**

- **FR-014**: The web page MUST obtain all data through the API.
- **FR-015**: The web page MUST NOT decode, filter, sort, aggregate, or derive data values. It MAY format values for display, apply visual styling, and calculate on-screen geometry.
- **FR-016**: The API MUST deliver data ready to render, including party colours and vote breakdowns as structured lists. Missing preparation MUST be added in the data or API layer.
- **FR-017**: Changes to what the API delivers MUST be reflected in the documented data contract between the API and the web page.

**Data freshness**

- **FR-021**: Newly loaded data MUST appear on the site within one day, without any code change.
- **FR-022**: The chosen framework MUST allow data to be updated more often later, up to showing it on the next visit, without another migration. The decision record MUST state how.

**Transition**

- **FR-018**: After the new pages are accepted, only one web application MUST remain in use; if the framework changes, the old one is retired.
- **FR-019**: A guide MUST explain how to run the web page, add a page, add a navigation link, and change a card.
- **FR-020**: Automated checks MUST cover the starting page, navigation, poll cards, and the empty and error states.

### Key Entities

- **Poll outcome**: One vote in the Folketing: case category, poll type, outcome, meeting date, short title, totals (for, against, blank, absent), share of for versus against.
- **Party vote breakdown**: Per party within a poll: abbreviation, side (for, against, absent), number of votes, colour.
- **Framework decision record**: Candidates, assessment per criterion, chosen option, rationale, upsides, downsides, approval date.
- **Navigation entry**: A label and the page it leads to.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: 100% of candidates in the decision record are assessed against all 10 criteria, and the owner has approved one.
- **SC-002**: Every element of the Poll Card Structure is present for all 20 polls, with numbers identical to those delivered by the data service.
- **SC-003**: Using only the guide, the owner adds a new empty page with a navigation link in under 1 hour.
- **SC-004**: Visitors can get from the starting page to the poll outcomes with one click.
- **SC-005**: The poll cards are visible within 3 seconds on a typical broadband connection.
- **SC-006**: No horizontal scrolling is needed on screens 360 pixels wide or wider.
- **SC-007**: The owner confirms after review that the look is modern.

## Assumptions

- The page heading and navigation link read "Seneste afstemninger" ("Latest votes"; the current heading is "Meetings"). All text visitors see, including dates, empty, and error messages, is in Danish. The owner's guide is in English.
- Cards are not expandable in this feature; the extra collapsed and expanded content will be specified later.
- MP profiles, statistics pages, filtering, search, paging beyond the latest 20 polls, user accounts, and dark mode are out of scope for this feature. The framework must still be able to support filtering, searching, sorting, and interactive charts later; visitor accounts, saved views, and custom dashboards are not expected.
- Matching the current card structure does not require a pixel-identical result; spacing and typography may be modernised.
- The existing data service and database remain; only the data shape needed for FR-016 changes.
- The web application continues to live in its own component repository, as established by feature 002.
- The site will be publicly hosted, now or within about a year. The framework is judged for that, but deploying and securing the public site is not part of this feature.
- The owner knows Python and basic HTML/CSS, not JavaScript or modern web frameworks.
- The owner accepts about 30 hours of learning before being able to make routine changes.
