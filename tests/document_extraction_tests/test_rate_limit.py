import time

from document_extraction.download_worker import DownloadWorker


class FakeResponse:
    content = b"%PDF-1.4 x"
    status_code = 200

    def raise_for_status(self):
        pass


def test_never_exceeds_limit_under_load(monkeypatch):
    times = []

    def fake_get(url, timeout=None, **kw):
        times.append(time.time())
        return FakeResponse()

    monkeypatch.setattr("document_extraction.download_worker.requests.get", fake_get)
    w = DownloadWorker(db=None)
    for i in range(12):
        w.fetch(f"https://www.ft.dk/{i}.pdf")
    # 12 requests, limit 5/s -> total span must be >= (12-5)/5 = 1.4 s
    span = times[-1] - times[0]
    assert span >= 1.3
    # no 1-second window contains more than 5 calls
    for t in times:
        in_window = sum(1 for u in times if t <= u < t + 1.0)
        assert in_window <= 5
