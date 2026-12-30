# Feature Specification: Poll Search, Outcome Filter and Dark Theme

**Feature Branch**: `004-poll-search-dark-mode`

**Created**: 2026-12-30

**Status**: Draft

**Input**: User description: "Specify the search, filter and dark mode shown in the planning demo of feature 003 as a new feature." Owner's choices: search and filter cover all polls; older polls load as the user scrolls down; the page is light on first visit.

## Clarifications

### Session 2026-12-30

- Q: When several words are typed, which polls match? → A: Those whose title contains every word, in any order.
- Q: Does search also cover the full legal title, which the card does not show? → A: Yes, both the card title and the full title.
- Q: Do search text and outcome choice survive a reload and work as a link? → A: Yes, they are kept in the page address; the scroll position is not.
- Q: How far down the list must scrolling stay smooth? → A: About 500 polls.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Browse older polls by scrolling (Priority: P1)

A visitor scrolls down the "Seneste afstemninger" page and older polls appear, without pressing anything, until they reach the oldest one.

**Why this priority**: Today only the 20 latest polls can be seen. Search and filtering also rely on showing long result lists this way.

**Independent Test**: Scroll past the 20th card and confirm that older cards appear in date order, with working charts, down to the oldest poll.

**Acceptance Scenarios**:

1. **Given** the page shows the latest polls, **When** the visitor scrolls near the bottom, **Then** the next older polls are added below, newest first, with no poll repeated or skipped.
2. **Given** more polls are being loaded, **When** they have not arrived yet, **Then** the page shows that it is loading.
3. **Given** the oldest poll is shown, **When** the visitor reaches the bottom, **Then** the page says there are no more polls and loads nothing further.
4. **Given** loading older polls fails, **When** the failure occurs, **Then** the polls already shown remain, and the visitor sees a message and can try again.

---

### User Story 2 - Search polls (Priority: P2)

A visitor types words into a search field above the cards and sees the matching polls from the whole history.

**Why this priority**: Finding a particular poll among thousands by scrolling is not practical.

**Independent Test**: Search for a word from the title of a poll that is not among the 20 latest, and confirm that the poll is shown.

**Acceptance Scenarios**:

1. **Given** the latest polls are shown, **When** the visitor types a word, **Then** only polls whose card title or full title contains it are shown, newest first, regardless of upper or lower case.
2. **Given** a search is active, **When** there are more matches than fit at once, **Then** scrolling loads further matches.
3. **Given** a search matches nothing, **When** the results arrive, **Then** the page says that no polls match.
4. **Given** a search is active, **When** the visitor empties the field, **Then** the latest polls are shown again.
5. **Given** a search and outcome choice, **When** the visitor reloads the page or opens its address elsewhere, **Then** the same search, choice and results are shown, starting at the newest match.

---

### User Story 3 - Filter by outcome (Priority: P2)

A visitor chooses "Alle", "Vedtaget" or "Forkastet" to limit the list by outcome.

**Why this priority**: It was part of the planning demo and shares the result list with search.

**Independent Test**: Choose "Forkastet" and confirm that every card shown, also after scrolling, has the outcome "Forkastet".

**Acceptance Scenarios**:

1. **Given** "Alle" is selected, **When** the visitor chooses "Vedtaget" or "Forkastet", **Then** only polls with that outcome are shown and the chosen button is highlighted.
2. **Given** a search is active, **When** the visitor chooses an outcome, **Then** only polls matching both are shown.

---

### User Story 4 - Dark theme (Priority: P3)

A visitor switches "Mørkt tema" on or off in the side pane, and the site remembers the choice.

**Why this priority**: Comfort only; it gives no access to more information.

**Independent Test**: Switch the dark theme on, reload the page, and confirm that it is still dark and all text and charts are readable.

**Acceptance Scenarios**:

1. **Given** a first visit, **When** the page opens, **Then** it is light, whatever the browser's colour preference.
2. **Given** the light theme, **When** the visitor switches "Mørkt tema" on, **Then** the whole page, including cards and charts, turns dark at once.
3. **Given** the visitor chose a theme, **When** they reload or return later, **Then** the page opens in that theme without first showing the other one.

### Edge Cases

- The search text contains only spaces: treated as empty.
- The search text contains characters such as `%`, `_`, quotes or `<`: treated as ordinary text.
- The visitor keeps typing while earlier results are still on the way: only results for the latest text and filter are shown.
- The visitor changes search or filter after scrolling far down: the list starts again from the newest match.
- A new poll arrives between two loads: no card is shown twice.
- The browser does not allow remembering the choice: the theme switch still works for the current page.
- A party colour is white or very dark: its segment remains visible in both themes.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The polls page MUST load older polls automatically as the visitor approaches the bottom of the list, until no more exist.
- **FR-002**: The list MUST be ordered newest first, with no poll repeated or skipped between loads.
- **FR-003**: The page MUST show distinct states for loading more, no more polls, no matches, and failure with a way to retry.
- **FR-004**: The page MUST offer a search field with the placeholder "Søg i afstemninger…".
- **FR-005**: Search MUST cover all polls and match both the card title and the case's full title, ignoring case, including the Danish letters æ, ø and å. With several words, a poll matches only if every word appears in one of the two titles, in any order.
- **FR-006**: The page MUST offer the outcome choices "Alle", "Vedtaget" and "Forkastet", with "Alle" selected at first.
- **FR-007**: Search and outcome filter MUST combine, and both MUST apply to polls loaded by scrolling.
- **FR-008**: Results MUST update while the visitor types, without a separate search button and without reloading the whole page.
- **FR-009**: Searching and filtering MUST happen in the data layer behind the web page; the web page only shows what it receives.
- **FR-010**: Existing users of the poll data without search or filter MUST keep getting the same results as before.
- **FR-011**: Cards added by scrolling, search or filter MUST look and behave like the first cards, including charts and tooltips.
- **FR-012**: The side pane MUST offer a "Mørkt tema" switch, also in the narrow-window menu.
- **FR-013**: The first visit MUST use the light theme; the visitor's choice MUST be remembered on that browser.
- **FR-014**: All new controls MUST be usable with the keyboard and have readable names.
- **FR-015**: The page address MUST reflect the search text and outcome choice; opening or reloading that address MUST show the same controls and results. An unknown outcome value in the address counts as "Alle". Search text longer than 200 characters is cut to 200.

### Key Entities

- **Poll outcome**: One voting result, as shown on a card; search uses its card title and the case's full title, the filter its outcome.
- **List request**: What the visitor wants to see: search text, outcome choice and how far down they have scrolled.
- **Theme choice**: Light or dark, kept on the visitor's browser.

## Visual Requirements

- **Reference**: [planning demo](../003-web-framework-decision/reference/planning-demo.html) ([desktop](../003-web-framework-decision/reference/planning-demo-desktop.png), [phone](../003-web-framework-decision/reference/planning-demo-phone.png)) for the search field, outcome buttons and theme switch. Accepted differences: real titles and data; no "Udkast med opdigtede data" subtitle. Card styling stays as accepted in feature 003.
- **Theme**: light and dark. Light on first visit, also for a browser preferring dark.
- **Layout**: search field and outcome buttons in one row between the heading and the cards, wrapping to two rows on narrow windows; the theme switch at the bottom of the side pane.
- **Target browsers and widths**: Firefox on the owner's computer, 360 px and wider.
- **Labels and colours**: "Søg i afstemninger…", "Alle", "Vedtaget", "Forkastet", "Mørkt tema". Party colours and the for/against colours are the same in both themes.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: A visitor can reach any poll in the history from the polls page.
- **SC-002**: A visitor finds a known poll, by a word from its title, in under 15 seconds.
- **SC-003**: Search and filter results appear within 1 second of the visitor pausing typing or choosing, on the owner's computer.
- **SC-004**: Older polls appear within 1 second of reaching the bottom, on the owner's computer.
- **SC-005**: All text, controls and chart segments are readable in both themes at 360 px and wider, with no horizontal scrolling.
- **SC-006**: The owner approves the controls and both themes with real data before the feature is complete.
- **SC-007**: With 500 polls loaded on the owner's computer, scrolling has no noticeable stutter, older polls still meet SC-004 and switching theme takes under 1 second.

## Assumptions

- Search does not cover case numbers, categories or other case texts. The full title is searched but not shown, so a match may not be visible on its card.
- Words may match parts of longer words ("fangst" finds "CO2-fangst").
- Scroll position is not kept after a reload and is not part of a shared link.
- The theme choice is stored only in the visitor's browser; there are no user accounts.
- Feature 003 is in place; this feature extends its polls page and poll data access.
