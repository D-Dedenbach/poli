import hashlib
import logging

import pymupdf
import pytest

from document_extraction import pdf_cache
from document_extraction.download_worker import DownloadWorker
from document_extraction.extraction_worker import ExtractionWorker


class FakeResponse:
    content = b"%PDF-1.4 fake"
    status_code = 200
    headers = {}

    def raise_for_status(self):
        pass


def _pdf_bytes(text="verbose test"):
    doc = pymupdf.open()
    doc.new_page().insert_text((72, 72), text)
    return doc.tobytes()


def test_download_worker_logs_steps(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr("document_extraction.pdf_cache.CACHE_DIR", str(tmp_path))
    monkeypatch.setattr("document_extraction.download_worker.requests.get",
                        lambda url, timeout=None, **kw: FakeResponse())
    # inside window: Saturday
    import datetime
    from document_extraction import time_utils
    monkeypatch.setattr("document_extraction.download_worker.time_utils._now",
                        lambda: datetime.datetime(2026, 12, 12, 12, 0, tzinfo=time_utils.COPENHAGEN))
    w = DownloadWorker(db=None, cache_dir=str(tmp_path))
    with caplog.at_level(logging.INFO, logger="document_extraction.download"):
        w.fetch("https://www.ft.dk/x.pdf")
    msgs = [r.getMessage() for r in caplog.records if r.name == "document_extraction.download"]
    assert any("fetch start" in m for m in msgs)
    assert any("cached pdf" in m for m in msgs)


def test_download_worker_logs_window_closed(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr("document_extraction.pdf_cache.CACHE_DIR", str(tmp_path))
    import datetime
    from document_extraction import time_utils
    monkeypatch.setattr("document_extraction.download_worker.time_utils._now",
                        lambda: datetime.datetime(2026, 12, 14, 12, 0, tzinfo=time_utils.COPENHAGEN))
    w = DownloadWorker(db=None, cache_dir=str(tmp_path))
    with caplog.at_level(logging.INFO, logger="document_extraction.download"):
        assert w.fetch_if_allowed("https://www.ft.dk/x.pdf") is None
    assert any("window closed" in r.getMessage() for r in caplog.records)


def test_extraction_worker_logs_steps(db_conn, tmp_path, caplog):
    pdf_cache.CACHE_DIR = str(tmp_path)
    data = _pdf_bytes()
    h = hashlib.sha256(data).hexdigest()
    pdf_cache.write_pdf(data, h)
    w = ExtractionWorker(db=db_conn, cache_dir=str(tmp_path))
    with caplog.at_level(logging.INFO, logger="document_extraction.extraction"):
        w.process_one(file_id=1, document_id=1, source_url="u", date_modified="2024-01-01", content_hash=h)
        w.process_one(file_id=1, document_id=1, source_url="u", date_modified="2024-01-01", content_hash=h)  # no-op
    msgs = [r.getMessage() for r in caplog.records if r.name == "document_extraction.extraction"]
    assert any("extract start" in m for m in msgs)
    assert any("extract done" in m for m in msgs)
    assert any("stored" in m for m in msgs)
    assert any("skip existing" in m for m in msgs)


def test_pipeline_verbose_flag(monkeypatch, caplog):
    from document_extraction import pipeline
    monkeypatch.setattr(pipeline, "DB_PATH", ":memory:")
    # stub the run loop so main() returns instead of looping forever
    monkeypatch.setattr(pipeline, "run_loop", lambda *a, **k: None)
    from utils.db_connection import DBConnection
    DBConnection._instances = {}
    with caplog.at_level(logging.INFO, logger="document_extraction.pipeline"):
        rc = pipeline.main(["--verbose"])
    assert rc == 0
    assert any("verbose=True" in r.getMessage() for r in caplog.records)
    DBConnection._instances = {}
