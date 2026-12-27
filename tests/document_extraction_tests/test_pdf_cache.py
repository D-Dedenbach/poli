import hashlib

from document_extraction.pdf_cache import cache_path, write_pdf, read_pdf


def test_write_read_roundtrip(tmp_path, monkeypatch):
    monkeypatch.setattr("document_extraction.pdf_cache.CACHE_DIR", str(tmp_path))
    data = b"%PDF-1.4 fake bytes"
    h = hashlib.sha256(data).hexdigest()
    write_pdf(data)
    p = str(cache_path(h))
    assert p.endswith(h + ".pdf")
    assert read_pdf(h) == data


def test_idempotent_write(tmp_path, monkeypatch):
    monkeypatch.setattr("document_extraction.pdf_cache.CACHE_DIR", str(tmp_path))
    data = b"%PDF-1.4 fake"
    h = hashlib.sha256(data).hexdigest()
    write_pdf(data)
    first = cache_path(h).stat().st_mtime_ns
    write_pdf(data)  # second write must be a no-op
    assert cache_path(h).stat().st_mtime_ns == first
