- Always use uv run to run python commands. All python packages are to be installed via uv in .venv
- Never delete the database (currently data/data.duckdb)

# Repository Agent Rules

The project constitution (`.specify/memory/constitution.md`) takes precedence over this file.

## SDD Workflow Rules
1. Never start writing application code until `specs/<feature>/spec.md` and `specs/<feature>/plan.md` are drafted and approved.
2. Read the spec requirements carefully before proposing implementation steps.
3. Clearly document architecture decisions in plan.md. Note shortly why the decision was made, what the upsides and downsides of it are

## Web UI Rules
1. Verify in the owner's environment: their browser and version, with their colour-scheme preference, at a narrow and a wide window. Use a temporary browser profile.
2. Before reporting UI work as done, compare a screenshot with the reference or spec and list every difference, including intentional ones.
3. Reproduce a reported UI problem before fixing it. If you cannot, say so and ask for a screenshot; do not claim it is fixed or add speculative fixes.
4. Get the owner's approval of one representative component with real data before building the whole page.

## System Verification
- API tests: `uv run pytest tests/api` (from `components/api`)
- Ingestion tests: `uv run pytest tests/pipeline` (from `components/ingestion`)
- Data transformation tests: `uv run dbt test` (from `components/transform/dbt`)
- Workspace tests: `uv run pytest tests/workspace` (from the root repository)
