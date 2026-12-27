# `components.toml`

Committed in the root repository. It selects the component versions that work together.

```toml
[[component]]
name = "ingestion"
path = "components/ingestion"
url = "https://github.com/D-Dedenbach/poli-ingestion.git"
rev = "<40-character commit SHA>"
test = ["uv", "run", "pytest", "tests/pipeline"]
provides = ["raw", "pdf"]
consumes = []
```

| Component | `provides` | `consumes` | `test` (working directory) |
|-----------|------------|------------|----------------------------|
| ingestion | raw, pdf | | `uv run pytest tests/pipeline` |
| transform | marts | raw, pdf | `uv run pytest tests` (builds and tests dbt on a fixture database) |
| api | polls-api | marts | `uv run pytest tests/api` |
| webapp | | polls-api | `uv run pytest tests` |

Rules: `name` and `path` are unique; `rev` is a full SHA; every consumed name has exactly one provider.
