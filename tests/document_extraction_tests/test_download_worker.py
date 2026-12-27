import datetime
import hashlib
import threading
import time

import pytest

from document_extraction import time_utils
from document_extraction.download_worker import DownloadWorker


class FakeResponse:
    def __init__(self, content=b"%PDF-1.4 fake", status=200, headers=None):
        self.content = content
        self.status_code = status
        self.headers = headers or {}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise Exception(f"HTTP {self.status_code}")


@pytest.fixture
def mock_ft(monkeypatch):
    calls = []

    def fake_get(url, timeout=None, **kw):
        calls.append((url, time.time()))
        return FakeResponse()

    monkeypatch.setattr("document_extraction.download_worker.requests.get", fake_get)
    return calls


def test_fetch_caches_pdf(tmp_path, monkeypatch, mock_ft):
    monkeypatch.setattr("document_extraction.pdf_cache.CACHE_DIR", str(tmp_path))
    w = DownloadWorker(db=None, cache_dir=str(tmp_path))
    h = w.fetch("https://www.ft.dk/x.pdf")
    data = (tmp_path / f"{h}.pdf").read_bytes()
    assert data == b"%PDF-1.4 fake"
    assert h == hashlib.sha256(data).hexdigest()


def test_skips_outside_window(tmp_path, monkeypatch, mock_ft):
    monkeypatch.setattr("document_extraction.pdf_cache.CACHE_DIR", str(tmp_path))
    # Monday 2026-12-14 09:00 Copenhagen = outside window
    monkeypatch.setattr(time_utils, "_now", lambda: datetime.datetime(2026, 12, 14, 9, 0, tzinfo=time_utils.COPENHAGEN))
    monkeypatch.setattr("document_extraction.download_worker.time_utils._now", lambda: datetime.datetime(2026, 12, 14, 9, 0, tzinfo=time_utils.COPENHAGEN))
    w = DownloadWorker(db=None, cache_dir=str(tmp_path))
    assert w.fetch_if_allowed("https://www.ft.dk/x.pdf") is None
    assert mock_ft == []


def test_no_requests_outside_window(tmp_path, monkeypatch, mock_ft):
    monkeypatch.setattr("document_extraction.pdf_cache.CACHE_DIR", str(tmp_path))
    monkeypatch.setattr("document_extraction.download_worker.time_utils._now", lambda: datetime.datetime(2026, 12, 14, 12, 0, tzinfo=time_utils.COPENHAGEN))
    w = DownloadWorker(db=None, cache_dir=str(tmp_path))
    w.run_once(["https://www.ft.dk/a.pdf", "https://www.ft.dk/b.pdf"])
    assert mock_ft == []


def test_resume_inside_window(tmp_path, monkeypatch, mock_ft):
    monkeypatch.setattr("document_extraction.pdf_cache.CACHE_DIR", str(tmp_path))
    # Saturday 2026-12-12 12:00 Copenhagen = inside window
    monkeypatch.setattr("document_extraction.download_worker.time_utils._now", lambda: datetime.datetime(2026, 12, 12, 12, 0, tzinfo=time_utils.COPENHAGEN))
    w = DownloadWorker(db=None, cache_dir=str(tmp_path))
    w.run_once(["https://www.ft.dk/a.pdf"])
    assert len(mock_ft) == 1
