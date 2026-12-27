"""Configuration for the PDF ingest pipeline (feature 001).

All values are configurable here; see spec FR-001/002/005/026 and plan.md.
"""

import datetime

# Fetch rate limit (FR-002): requests per second to ft.dk, fetching only.
RATE_LIMIT_PER_SECOND = 5

# Retry policy (FR-003/FR-005): transient errors are retried with exponential
# backoff + jitter, honouring Retry-After, up to MAX_ATTEMPTS with COOLDOWN between
# attempts. After the cap the status becomes `failed_permanent`.
MAX_ATTEMPTS = 5
RETRY_COOLDOWN_SECONDS = 60

# Document type allowlist (FR-001): ordered, highest priority first.
# Fetch order is newest `opdateringsdato` first across all listed types;
# type rank only breaks ties between equal dates.
INCLUDED_DOCUMENT_TYPES = [
    "Forslagstekst",
    "Kommissionsforslag",
    "Aktstykke",
    "Fremsættelsestale",
    "Redegørelse",
    "Ministerredegørelse",
    "Beretning",
    "Statsrevisorbemærkning",
    "Indstilling til EB",
    "Godkendelsesindstilling",
    "Bilag",
    "Grundnotat",
    "Notat",
    "Info-note",
    "EU-note",
]

# Extractor identity (FR-010/FR-011): part of the idempotency key. Bump
# EXTRACTOR_VERSION to trigger re-extraction of stale documents from cache.
EXTRACTOR_NAME = "pymupdf4llm"
EXTRACTOR_VERSION = "2.2"

# Download time windows (FR-026): see time_utils.is_allowed_download_window.
# Windows: all weekend days; weekdays before 08:00 and from 17:00,
# Europe/Copenhagen. Extraction runs 24/7 and is not time-gated.
DOWNLOAD_WINDOWS_ENABLED = True

# Paths
DB_PATH = "data/data.duckdb"
PDF_CACHE_DIR = "data/pdf_cache"

# Verbose mode: when true, both workers log every step (fetch, cache write,
# window open/close, extraction start/done, store) at INFO level.
# Overridable via the PDF_PIPELINE_VERBOSE environment variable ("1"/"true").
import os as _os
VERBOSE = _os.environ.get("PDF_PIPELINE_VERBOSE", "").lower() in ("1", "true", "yes")
