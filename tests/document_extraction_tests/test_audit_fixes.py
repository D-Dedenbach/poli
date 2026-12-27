"""Tests for audit fixes: no_text attempt status, retry cooldown, offsets cleanup."""

import hashlib
import time

import pymupdf
import pytest


def test_no_text_attempt_logged_as_failed_permanent(db_conn, tmp_path, monkeypatch):
    from document_extraction import pdf_cache
    from document_extraction.extraction_worker import ExtractionWorker
    pdf_cache.CACHE_DIR = str(tmp_path)
    # fully image-only PDF
    doc = pymupdf.open()
    page = doc.new_page()
    pix = pymupdf.Pixmap(pymupdf.csRGB, pymupdf.IRect(0, 0, 50, 50))
    page.insert_image(pymupdf.Rect(0, 0, 100, 100), pixmap=pix)
    data = doc.tobytes()
    h = hashlib.sha256(data).hexdigest()
    pdf_cache.write_pdf(data, h)
    w = ExtractionWorker(db=db_conn, cache_dir=str(tmp_path))
    w.process_one(file_id=77, document_id=1, source_url="u", date_modified="2024-01-01", content_hash=h)
    v = db_conn.query("select status from pdf.document_version where file_id=77").iloc[0]["status"]
    a = db_conn.query("select status, error_type from pdf.processing_attempt where file_id=77").iloc[0]
    assert v == "no_text"
    assert a["status"] == "failed_permanent"          # FR-018 enum, not "no_text"
    assert a["error_type"] == "no_text_scanned"        # FR-015/FR-019


def test_retry_applies_cooldown(monkeypatch):
    import document_extraction.download_worker as dw
    monkeypatch.setattr(dw.config, "MAX_ATTEMPTS", 2)
    monkeypatch.setattr(dw.config, "RETRY_COOLDOWN_SECONDS", 30)
    sleeps = []
    monkeypatch.setattr(dw.time, "sleep", lambda s: sleeps.append(s))

    class Resp:
        status_code = 500
        content = b"x"
        headers = {}
        def raise_for_status(self):
            import requests
            e = requests.HTTPError("500"); e.response = self; raise e

    monkeypatch.setattr(dw.requests, "get", lambda url, timeout=None, **kw: Resp())
    w = dw.DownloadWorker(db=None)
    with pytest.raises(Exception):
        w.fetch_with_retry("https://www.ft.dk/x.pdf")
    # cooldown must be included in the backoff sleep (FR-005)
    assert sleeps and sleeps[0] >= 30


def test_extractor_page_offsets_single_computation():
    from document_extraction.extractor import extract_pdf_bytes
    doc = pymupdf.open()
    doc.new_page().insert_text((72, 72), "Page one text here")
    doc.new_page().insert_text((72, 72), "Page two text here")
    r = extract_pdf_bytes(doc.tobytes())
    # offsets must exactly match chunk boundaries in raw_markdown
    assert r["page_offsets"][0] == 0
    assert len(r["page_offsets"]) == 2
    assert r["raw_markdown"][r["page_offsets"][1]:].startswith("Page two")
