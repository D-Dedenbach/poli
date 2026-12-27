"""Append-only writes to the `pdf` schema in DuckDB (FR-011, FR-018, FR-021).

Nothing here ever UPDATEs or DELETEs; the raw layer is append-only and
current/superseded status is derived in dbt. Document version + attempt log
are written in a single transaction (FR-021). Never delete data/data.duckdb.
"""

import json

from utils.db_connection import DBConnection

SCHEMA_DDL = [
    "CREATE SCHEMA IF NOT EXISTS pdf",
    """
    CREATE TABLE IF NOT EXISTS pdf.document_version (
        file_id BIGINT NOT NULL,
        document_id BIGINT,
        source_url VARCHAR NOT NULL,
        date_modified TIMESTAMPTZ,
        content_hash VARCHAR(64) NOT NULL,
        page_count INTEGER NOT NULL,
        extractor_name VARCHAR NOT NULL,
        extractor_version VARCHAR NOT NULL,
        extractor_config_hash VARCHAR(64) NOT NULL,
        extracted_at TIMESTAMPTZ NOT NULL,
        raw_markdown VARCHAR NOT NULL,
        page_offsets BIGINT[] NOT NULL,
        page_classes VARCHAR[] NOT NULL,
        status VARCHAR NOT NULL,  -- complete | partial | no_text
        char_count INTEGER NOT NULL,
        chars_per_page DOUBLE NOT NULL,
        non_alpha_ratio DOUBLE NOT NULL,
        language VARCHAR,
        approx_token_count INTEGER NOT NULL,
        suspect_encoding BOOLEAN NOT NULL DEFAULT false,
        PRIMARY KEY (file_id, content_hash, extractor_name, extractor_version, extractor_config_hash)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS pdf.processing_attempt (
        id BIGINT NOT NULL,  -- app-generated (DuckDB lacks IDENTITY); unique per insert
        file_id BIGINT NOT NULL,
        attempt_no INTEGER NOT NULL,
        ts TIMESTAMPTZ NOT NULL,
        status VARCHAR NOT NULL,  -- success | partial | failed_transient | failed_permanent | cancelled
        error_type VARCHAR,       -- FR-019 taxonomy; NULL on success
        http_status INTEGER,
        duration_ms INTEGER NOT NULL
    )
    """,
]

INSERT_VERSION = """
INSERT INTO pdf.document_version (
    file_id, document_id, source_url, date_modified, content_hash, page_count,
    extractor_name, extractor_version, extractor_config_hash, extracted_at,
    raw_markdown, page_offsets, page_classes, status, char_count, chars_per_page,
    non_alpha_ratio, language, approx_token_count, suspect_encoding
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""

INSERT_ATTEMPT = """
INSERT INTO pdf.processing_attempt (
    id, file_id, attempt_no, ts, status, error_type, http_status, duration_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
"""


def ensure_schema(db: DBConnection) -> None:
    for stmt in SCHEMA_DDL:
        db.execute(stmt)


def insert_document_version(db: DBConnection, row: dict) -> None:
    # Defensive duplicate check for the idempotency key (FR-011); the PRIMARY KEY
    # also rejects duplicates at the database level.
    exists = db.query(
        "SELECT 1 FROM pdf.document_version WHERE file_id=? AND content_hash=? "
        "AND extractor_name=? AND extractor_version=? AND extractor_config_hash=?",
        (row["file_id"], row["content_hash"], row["extractor_name"],
         row["extractor_version"], row["extractor_config_hash"]),
    )
    if len(exists) > 0:
        raise ValueError("duplicate idempotency key: version row already exists")
    db.execute(
        INSERT_VERSION,
        (
            row["file_id"], row["document_id"], row["source_url"], row["date_modified"],
            row["content_hash"], row["page_count"], row["extractor_name"],
            row["extractor_version"], row["extractor_config_hash"], row["extracted_at"],
            row["raw_markdown"], row["page_offsets"], row["page_classes"], row["status"],
            row["char_count"], row["chars_per_page"], row["non_alpha_ratio"],
            row["language"], row["approx_token_count"], row["suspect_encoding"],
        ),
    )


def log_attempt(db: DBConnection, attempt: dict) -> None:
    """Append a single processing-attempt row (for failures with no version row)."""
    import datetime
    if not attempt.get("ts"):
        attempt = {**attempt, "ts": datetime.datetime.now(datetime.timezone.utc).isoformat()}
    next_id = int(db.query("SELECT COALESCE(MAX(id), 0) + 1 AS n FROM pdf.processing_attempt")["n"][0])
    db.execute(
        INSERT_ATTEMPT,
        (
            next_id, attempt["file_id"], attempt["attempt_no"], attempt["ts"],
            attempt["status"], attempt.get("error_type"),
            attempt.get("http_status"), attempt["duration_ms"],
        ),
    )


def store_result(db: DBConnection, version: dict, attempt: dict) -> None:
    """Atomically append one document version and its attempt log row (FR-021)."""
    import datetime
    if not attempt.get("ts"):
        attempt = {**attempt, "ts": datetime.datetime.now(datetime.timezone.utc).isoformat()}
    con = db._connection
    con.execute("BEGIN TRANSACTION")
    try:
        insert_document_version(db, version)
        next_id = int(db.query("SELECT COALESCE(MAX(id), 0) + 1 AS n FROM pdf.processing_attempt")["n"][0])
        db.execute(
            INSERT_ATTEMPT,
            (
                next_id, attempt["file_id"], attempt["attempt_no"], attempt.get("ts"),
                attempt["status"], attempt.get("error_type"),
                attempt.get("http_status"), attempt["duration_ms"],
            ),
        )
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
