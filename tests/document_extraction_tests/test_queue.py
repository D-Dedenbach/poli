"""Queue selection tests (FR-001, SC-002) against a synthetic raw schema."""

import pytest

from document_extraction.queue import build_fetch_queue


@pytest.fixture
def raw_db(tmp_path):
    import duckdb
    from utils.db_connection import DBConnection
    DBConnection._instances = {}
    conn = DBConnection(str(tmp_path / "q.duckdb"))
    conn.connect()
    c = conn._connection
    c.execute("CREATE SCHEMA raw")
    c.execute("""CREATE TABLE raw.document_type (id INTEGER, type VARCHAR)""")
    c.execute("""CREATE TABLE raw.document (id BIGINT, typeid INTEGER)""")
    c.execute("""CREATE TABLE raw.file (id BIGINT, dokumentid BIGINT, filurl VARCHAR,
                   opdateringsdato TIMESTAMP, format VARCHAR)""")
    types = [(1, "Forslagstekst"), (2, "Bilag"), (3, "Spørgsmål")]
    c.executemany("INSERT INTO raw.document_type VALUES (?, ?)", types)
    c.executemany("INSERT INTO raw.document VALUES (?, ?)",
                  [(10, 1), (11, 2), (12, 3), (13, 1)])
    files = [
        (100, 10, "https://x/a.pdf", "2024-03-01", "PDF"),    # Forslagstekst, newer
        (101, 11, "https://x/b.pdf", "2024-05-01", "pdf"),    # Bilag, newest
        (102, 12, "https://x/c.pdf", "2024-06-01", "PDF"),    # Spørgsmål (excluded)
        (103, 13, "https://x/d.docx", "2024-07-01", "DOCX"),  # not a pdf
        (104, 999, "https://x/e.pdf", "2024-08-01", "PDF"),   # no document row -> untyped
    ]
    c.executemany("INSERT INTO raw.file VALUES (?, ?, ?, ?, ?)", files)
    yield conn
    DBConnection._instances = {}


def test_order_and_allowlist(raw_db):
    q = build_fetch_queue(raw_db, included_types=["Forslagstekst", "Bilag"])
    ids = list(q["id"])
    # newest first across included types: 101 (2024-05) then 100 (2024-03)
    assert ids == [101, 100]
    # excluded type and non-pdf and untyped never appear
    assert 102 not in ids and 103 not in ids and 104 not in ids


def test_untyped_files_never_fetched(raw_db):
    q = build_fetch_queue(raw_db, included_types=["Forslagstekst", "Bilag", "Spørgsmål"])
    assert 104 not in list(q["id"])
