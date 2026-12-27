"""The run loop must survive per-URL failures: log an attempt row and move on."""

import datetime
import threading

import pytest
import requests

from document_extraction import time_utils
from document_extraction.pipeline import run_loop


def _queue_rows():
    return [
        dict(id=1, dokumentid=10, filurl="https://x/missing.pdf", opdateringsdato="2024-01-02"),
        dict(id=2, dokumentid=11, filurl="https://x/ok.pdf", opdateringsdato="2024-01-01"),
    ]


class Resp:
    def __init__(self, status, content=b"%PDF-1.4 ok", headers=None):
        self.status_code = status
        self.content = content
        self.headers = headers or {}

    def raise_for_status(self):
        if self.status_code >= 400:
            e = requests.HTTPError(f"{self.status_code}")
            e.response = self
            raise e


def test_404_logged_and_loop_continues(db_conn, tmp_path, monkeypatch):
    from document_extraction import pdf_cache
    from document_extraction.download_worker import DownloadWorker
    from document_extraction.extraction_worker import ExtractionWorker
    pdf_cache.CACHE_DIR = str(tmp_path)

    import hashlib
    import pymupdf
    doc = pymupdf.open()
    doc.new_page().insert_text((72, 72), "still alive after the 404, with enough text to be a full page")
    ok_data = doc.tobytes()
    ok_hash = hashlib.sha256(ok_data).hexdigest()
    pdf_cache.write_pdf(ok_data, ok_hash)

    def fake_get(url, timeout=None, **kw):
        if "missing" in url:
            return Resp(404)
        return Resp(200, content=ok_data)

    monkeypatch.setattr("document_extraction.download_worker.requests.get", fake_get)
    monkeypatch.setattr("document_extraction.download_worker.time.sleep", lambda s: None)
    monkeypatch.setattr("document_extraction.download_worker.config.RETRY_COOLDOWN_SECONDS", 0)

    # window open (Saturday)
    sat = datetime.datetime(2026, 12, 12, 12, 0, tzinfo=time_utils.COPENHAGEN)
    monkeypatch.setattr("document_extraction.download_worker.time_utils._now", lambda: sat)

    monkeypatch.setattr("document_extraction.pipeline.build_fetch_queue", lambda db: _queue_rows())

    dl = DownloadWorker(db=db_conn, cache_dir=str(tmp_path))
    ex = ExtractionWorker(db=db_conn, cache_dir=str(tmp_path))
    stop = threading.Event()

    orig = ex.process_one
    def process_and_stop(*a, **k):
        r = orig(*a, **k)
        stop.set()  # stop once the good URL was processed
        return r
    ex.process_one = process_and_stop

    run_loop(db_conn, dl, ex, stop, poll_interval=0.01)  # must NOT raise

    attempts = db_conn.query(
        "select file_id, status, error_type, http_status from pdf.processing_attempt order by file_id")
    rows = {int(r["file_id"]): r for _, r in attempts.iterrows()}
    # 404 -> failed_permanent / http_4xx, logged, loop continued
    assert rows[1]["status"] == "failed_permanent"
    assert rows[1]["error_type"] == "http_4xx"
    assert rows[1]["http_status"] == 404
    # second URL was still processed afterwards (success or partial both prove the loop continued)
    assert rows[2]["status"] in ("success", "partial")
    versions = db_conn.query("select count(*) c from pdf.document_version where file_id=2")["c"][0]
    assert versions == 1


def test_not_a_pdf_logged_and_loop_continues(db_conn, tmp_path, monkeypatch):
    from document_extraction import pdf_cache
    from document_extraction.download_worker import DownloadWorker
    from document_extraction.extraction_worker import ExtractionWorker
    pdf_cache.CACHE_DIR = str(tmp_path)

    monkeypatch.setattr("document_extraction.download_worker.requests.get",
                        lambda url, timeout=None, **kw: Resp(200, content=b"<html>not a pdf</html>"))
    monkeypatch.setattr("document_extraction.download_worker.time.sleep", lambda s: None)
    sat = datetime.datetime(2026, 12, 12, 12, 0, tzinfo=time_utils.COPENHAGEN)
    monkeypatch.setattr("document_extraction.download_worker.time_utils._now", lambda: sat)

    monkeypatch.setattr("document_extraction.pipeline.build_fetch_queue", lambda db: _queue_rows()[:1])

    dl = DownloadWorker(db=db_conn, cache_dir=str(tmp_path))
    ex = ExtractionWorker(db=db_conn, cache_dir=str(tmp_path))
    stop = threading.Event()

    calls = {"n": 0}
    orig_queue = _queue_rows
    def counting(db):
        calls["n"] += 1
        if calls["n"] >= 2:
            stop.set()
        return orig_queue()[:1]
    monkeypatch.setattr("document_extraction.pipeline.build_fetch_queue", counting)

    run_loop(db_conn, dl, ex, stop, poll_interval=0.01)
    a = db_conn.query("select status, error_type from pdf.processing_attempt where file_id=1").iloc[0]
    assert a["status"] == "failed_permanent"
    assert a["error_type"] == "not_a_pdf"
