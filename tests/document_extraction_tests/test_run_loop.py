"""Tests for the orchestration loop (the missing piece in pipeline.main)."""

import datetime
import hashlib
import threading
import time

import pymupdf
import pytest

from document_extraction import pdf_cache, time_utils
from document_extraction.pipeline import run_loop


def _pdf_bytes(text="loop test"):
    doc = pymupdf.open()
    doc.new_page().insert_text((72, 72), text)
    return doc.tobytes()


class FakeDownloadWorker:
    def __init__(self, hashes):
        self.hashes = hashes
        self.fetched = []

    def fetch_if_allowed(self, url):
        self.fetched.append(url)
        return self.hashes.get(url)

    def fetch_with_retry(self, url):
        self.fetched.append(url)
        return self.hashes.get(url)


class FakeExtractionWorker:
    def __init__(self):
        self.processed = []

    def process_one(self, file_id, document_id, source_url, date_modified, content_hash):
        self.processed.append(file_id)
        return (time.time(), time.time())


def _queue_rows():
    return [
        dict(id=1, dokumentid=10, filurl="https://x/a.pdf", opdateringsdato="2024-01-02"),
        dict(id=2, dokumentid=11, filurl="https://x/b.pdf", opdateringsdato="2024-01-01"),
    ]


def test_run_loop_downloads_then_extracts(db_conn, tmp_path, monkeypatch):
    pdf_cache.CACHE_DIR = str(tmp_path)
    data = _pdf_bytes()
    h = hashlib.sha256(data).hexdigest()
    pdf_cache.write_pdf(data, h)

    dl = FakeDownloadWorker({"https://x/a.pdf": h, "https://x/b.pdf": h})
    ex = FakeExtractionWorker()
    stop = threading.Event()

    monkeypatch.setattr(time_utils, "_now",
                        lambda: datetime.datetime(2026, 12, 12, 12, 0, tzinfo=time_utils.COPENHAGEN))  # Saturday: window open

    def fake_queue(db):
        return _queue_rows()

    monkeypatch.setattr("document_extraction.pipeline.build_fetch_queue", fake_queue)

    # stop after the loop has processed both documents
    orig_process = ex.process_one
    def process_and_stop(*a, **k):
        r = orig_process(*a, **k)
        if len(ex.processed) >= 2:
            stop.set()
        return r
    ex.process_one = process_and_stop

    run_loop(db_conn, dl, ex, stop, poll_interval=0.01)

    assert sorted(ex.processed) == [1, 2]          # both extracted, sequentially
    assert len(dl.fetched) == 2                     # both fetched during window
    # extraction must be sequential: processed one at a time (FakeExtractionWorker is sync,
    # so ordering is inherent); verify no overlap by construction — single-threaded loop
    n = db_conn.query("select count(*) c from pdf.document_version")["c"][0]
    # FakeExtractionWorker doesn't write rows, so just verify calls
    assert n == 0


def test_run_loop_no_download_outside_window(db_conn, tmp_path, monkeypatch):
    """Use the real DownloadWorker (mocked HTTP) so FR-026 gating is exercised."""
    from document_extraction.download_worker import DownloadWorker
    pdf_cache.CACHE_DIR = str(tmp_path)

    requests_made = []
    class Resp:
        content = b"%PDF-1.4 x"
        status_code = 200
        headers = {}
        def raise_for_status(self): pass
    def fake_get(url, timeout=None, **kw):
        requests_made.append(url)
        return Resp()
    monkeypatch.setattr("document_extraction.download_worker.requests.get", fake_get)

    dl = DownloadWorker(db=None, cache_dir=str(tmp_path))
    ex = FakeExtractionWorker()
    stop = threading.Event()

    # Monday 12:00 Copenhagen: window closed
    monkeypatch.setattr(time_utils, "_now",
                        lambda: datetime.datetime(2026, 12, 14, 12, 0, tzinfo=time_utils.COPENHAGEN))
    monkeypatch.setattr("document_extraction.download_worker.time_utils._now",
                        lambda: datetime.datetime(2026, 12, 14, 12, 0, tzinfo=time_utils.COPENHAGEN))

    calls = {"n": 0}
    def counting_queue(db):
        calls["n"] += 1
        if calls["n"] >= 2:
            stop.set()
        return _queue_rows()
    monkeypatch.setattr("document_extraction.pipeline.build_fetch_queue", counting_queue)

    run_loop(db_conn, dl, ex, stop, poll_interval=0.01)
    assert requests_made == []   # nothing downloaded outside the window (FR-026, SC-012)


def test_run_loop_graceful_stop(db_conn, monkeypatch):
    dl = FakeDownloadWorker({})
    ex = FakeExtractionWorker()
    stop = threading.Event()
    monkeypatch.setattr("document_extraction.pipeline.build_fetch_queue", lambda db: [])
    stop.set()  # already stopped
    run_loop(db_conn, dl, ex, stop, poll_interval=0.01)  # returns immediately
    assert dl.fetched == [] and ex.processed == []
