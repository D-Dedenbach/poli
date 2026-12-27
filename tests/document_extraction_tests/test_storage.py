import pytest

from utils.db_connection import DBConnection
from document_extraction.storage import ensure_schema


@pytest.fixture
def db(tmp_path):
    DBConnection._instances = {}
    conn = DBConnection(str(tmp_path / "test.duckdb"))
    conn.connect()
    yield conn
    DBConnection._instances = {}


def test_schema_created(db):
    ensure_schema(db)
    tables = db.query(
        "select table_schema, table_name from information_schema.tables "
        "where table_schema='pdf' order by 2"
    )
    names = set(tables["table_name"])
    assert {"document_version", "processing_attempt"} <= names

    cols = db.query("describe pdf.document_version")["column_name"].tolist()
    for c in [
        "file_id", "document_id", "source_url", "date_modified", "content_hash",
        "page_count", "extractor_name", "extractor_version", "extractor_config_hash",
        "extracted_at", "raw_markdown", "page_offsets", "page_classes", "status",
        "char_count", "chars_per_page", "non_alpha_ratio", "language",
        "approx_token_count", "suspect_encoding",
    ]:
        assert c in cols, f"missing column {c}"


def test_unique_idempotency_key_enforced(db):
    from document_extraction.storage import insert_document_version
    ensure_schema(db)
    row = dict(
        file_id=1, document_id=2, source_url="https://x/f.pdf",
        date_modified="2024-01-01", content_hash="a" * 64, page_count=1,
        extractor_name="pymupdf4llm", extractor_version="2.2",
        extractor_config_hash="b" * 64, extracted_at="2024-01-02",
        raw_markdown="# hi", page_offsets=[0], page_classes=["text"],
        status="complete", char_count=4, chars_per_page=4.0, non_alpha_ratio=0.1,
        language="da", approx_token_count=2, suspect_encoding=False,
    )
    insert_document_version(db, row)
    with pytest.raises(Exception):
        insert_document_version(db, row)  # duplicate 5-part key must be rejected


def test_atomic_write_version_and_attempt(db):
    ensure_schema(db)
    from document_extraction.storage import store_result
    store_result(
        db,
        version=dict(
            file_id=10, document_id=20, source_url="https://x/g.pdf",
            date_modified="2024-01-01", content_hash="c" * 64, page_count=2,
            extractor_name="pymupdf4llm", extractor_version="2.2",
            extractor_config_hash="d" * 64, extracted_at="2024-01-02",
            raw_markdown="# a\n# b", page_offsets=[0, 4], page_classes=["text", "text"],
            status="complete", char_count=8, chars_per_page=4.0, non_alpha_ratio=0.2,
            language="da", approx_token_count=4, suspect_encoding=False,
        ),
        attempt=dict(file_id=10, attempt_no=1, status="success", error_type=None,
                     http_status=200, duration_ms=12),
    )
    versions = db.query("select count(*) c from pdf.document_version where file_id=10")["c"][0]
    attempts = db.query("select count(*) c from pdf.processing_attempt where file_id=10")["c"][0]
    assert versions == 1 and attempts == 1


def test_no_orphan_version_without_log(db):
    # Simulate crash between the two inserts: if the second write fails,
    # the transaction must roll back so no orphan version row remains.
    ensure_schema(db)
    from document_extraction.storage import store_result
    bad_attempt = dict(file_id=99, attempt_no=1, status="success",
                      error_type=None, http_status=200, duration_ms=1,
                      ts="not-a-timestamp")  # forces failure inside the txn
    with pytest.raises(Exception):
        store_result(db, version=dict(
            file_id=99, document_id=1, source_url="u", date_modified="2024-01-01",
            content_hash="e" * 64, page_count=1, extractor_name="pymupdf4llm",
            extractor_version="2.2", extractor_config_hash="f" * 64,
            extracted_at="2024-01-02", raw_markdown="x", page_offsets=[0],
            page_classes=["text"], status="complete", char_count=1, chars_per_page=1.0,
            non_alpha_ratio=0.0, language="da", approx_token_count=1,
            suspect_encoding=False), attempt=bad_attempt)
    orphans = db.query("select count(*) c from pdf.document_version where file_id=99")["c"][0]
    assert orphans == 0
