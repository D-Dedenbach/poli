import time

import pytest

from document_extraction.download_worker import DownloadWorker


class Resp:
    def __init__(self, status, content=b"%PDF-1.4 x", headers=None):
        self.status_code = status
        self.content = content
        self.headers = headers or {}

    def raise_for_status(self):
        if self.status_code >= 400:
            import requests
            err = requests.HTTPError(f"{self.status_code}")
            err.response = self
            raise err


def test_transient_retried_with_backoff(monkeypatch):
    import document_extraction.download_worker as dw
    monkeypatch.setattr(dw.config, "MAX_ATTEMPTS", 3)
    monkeypatch.setattr(dw.config, "RETRY_COOLDOWN_SECONDS", 0)
    monkeypatch.setattr(dw.time, "sleep", lambda s: None)
    calls = []
    seq = [Resp(500, headers={"Retry-After": "0"}), Resp(500), Resp(200)]

    def fake_get(url, timeout=None, **kw):
        calls.append(time.time())
        return seq.pop(0)

    monkeypatch.setattr(dw.requests, "get", fake_get)
    w = DownloadWorker(db=None)
    h = w.fetch_with_retry("https://www.ft.dk/x.pdf")
    assert h is not None and len(calls) == 3


def test_permanent_not_retried(monkeypatch):
    import document_extraction.download_worker as dw
    import requests
    monkeypatch.setattr(dw.config, "MAX_ATTEMPTS", 5)
    calls = []

    def fake_get(url, timeout=None, **kw):
        calls.append(url)
        return Resp(404)

    monkeypatch.setattr(dw.requests, "get", fake_get)
    w = DownloadWorker(db=None)
    with pytest.raises(requests.HTTPError):
        w.fetch_with_retry("https://www.ft.dk/missing.pdf")
    assert len(calls) == 1


def test_cap_reached(monkeypatch):
    import document_extraction.download_worker as dw
    monkeypatch.setattr(dw.config, "MAX_ATTEMPTS", 2)
    monkeypatch.setattr(dw.config, "RETRY_COOLDOWN_SECONDS", 0)
    monkeypatch.setattr(dw.time, "sleep", lambda s: None)
    calls = []

    def fake_get(url, timeout=None, **kw):
        calls.append(url)
        return Resp(500)

    monkeypatch.setattr(dw.requests, "get", fake_get)
    w = DownloadWorker(db=None)
    with pytest.raises(Exception):
        w.fetch_with_retry("https://www.ft.dk/x.pdf")
    assert len(calls) == 2  # cap reached, no more attempts
