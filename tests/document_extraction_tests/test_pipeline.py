import pytest

from utils.db_connection import DBConnection
from document_extraction import pipeline


def test_db_unavailable_exits_nonzero(monkeypatch, tmp_path):
    # Point at a path that cannot be opened (a directory), simulating DB unavailability
    DBConnection._instances = {}
    monkeypatch.setattr(pipeline, "DB_PATH", str(tmp_path))  # a directory, not a file
    rc = pipeline.main([])
    assert rc != 0


def test_restart_no_duplicates(db_conn, tmp_path, monkeypatch):
    from document_extraction import pdf_cache
    from document_extraction.extraction_worker import ExtractionWorker
    pdf_cache.CACHE_DIR = str(tmp_path)
    import hashlib
    import pymupdf
    doc = pymupdf.open()
    doc.new_page().insert_text((72, 72), "dup test")
    data = doc.tobytes()
    h = hashlib.sha256(data).hexdigest()
    pdf_cache.write_pdf(data, h)
    w = ExtractionWorker(db=db_conn, cache_dir=str(tmp_path))
    w.process_one(file_id=42, document_id=1, source_url="u", date_modified="2024-01-01", content_hash=h)
    # simulate restart: process again — must be a no-op, no duplicate version
    w.process_one(file_id=42, document_id=1, source_url="u", date_modified="2024-01-01", content_hash=h)
    n = db_conn.query("select count(*) c from pdf.document_version where file_id=42")["c"][0]
    assert n == 1


def test_idempotent_rerun_noop(db_conn, tmp_path):
    from document_extraction import pdf_cache
    from document_extraction.extraction_worker import ExtractionWorker
    pdf_cache.CACHE_DIR = str(tmp_path)
    import hashlib
    import pymupdf
    doc = pymupdf.open()
    doc.new_page().insert_text((72, 72), "noop")
    data = doc.tobytes()
    h = hashlib.sha256(data).hexdigest()
    pdf_cache.write_pdf(data, h)
    w = ExtractionWorker(db=db_conn, cache_dir=str(tmp_path))
    r1 = w.process_one(file_id=7, document_id=1, source_url="u", date_modified="2024-01-01", content_hash=h)
    r2 = w.process_one(file_id=7, document_id=1, source_url="u", date_modified="2024-01-01", content_hash=h)
    assert r2 is None  # skipped as no-op
    n = db_conn.query("select count(*) c from pdf.document_version where file_id=7")["c"][0]
    assert n == 1
