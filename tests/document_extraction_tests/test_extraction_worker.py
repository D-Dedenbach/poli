import datetime
import hashlib

from document_extraction.extraction_worker import ExtractionWorker


def _pdf_bytes(text="Hello page"):
    import pymupdf
    doc = pymupdf.open()
    doc.new_page().insert_text((72, 72), text)
    return doc.tobytes()


def test_sequential_no_overlap(tmp_path, db_conn):
    from document_extraction import pdf_cache
    pdf_cache.CACHE_DIR = str(tmp_path)
    data = _pdf_bytes()
    h = hashlib.sha256(data).hexdigest()
    pdf_cache.write_pdf(data, h)
    w = ExtractionWorker(db=db_conn, cache_dir=str(tmp_path))
    interval = w.process_one(file_id=1, document_id=2, source_url="u", date_modified="2024-01-01", content_hash=h)
    # exactly one interval, start <= end
    assert interval is not None
    s, e = interval
    assert s <= e
    versions = db_conn.query("select count(*) c from pdf.document_version where file_id=1")["c"][0]
    assert versions == 1


def test_stores_version_row(db_conn, tmp_path):
    from document_extraction import pdf_cache
    pdf_cache.CACHE_DIR = str(tmp_path)
    data = _pdf_bytes("Hej dansk æøå")
    h = hashlib.sha256(data).hexdigest()
    pdf_cache.write_pdf(data, h)
    w = ExtractionWorker(db=db_conn, cache_dir=str(tmp_path))
    w.process_one(file_id=5, document_id=6, source_url="u2", date_modified="2024-01-01", content_hash=h)
    row = db_conn.query("select * from pdf.document_version where file_id=5")
    assert len(row) == 1
    r = row.iloc[0]
    assert r["extractor_name"] == "pymupdf4llm"
    assert r["status"] in ("complete", "partial")
    assert r["page_count"] >= 1
    assert r["language"] == "da"
