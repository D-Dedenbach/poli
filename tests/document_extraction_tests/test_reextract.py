import hashlib


def test_reextracts_stale_without_network(db_conn, tmp_path, monkeypatch):
    from document_extraction import pdf_cache
    from document_extraction.extraction_worker import ExtractionWorker
    from document_extraction.pipeline import list_stale_versions
    import pymupdf
    pdf_cache.CACHE_DIR = str(tmp_path)
    doc = pymupdf.open()
    doc.new_page().insert_text((72, 72), "stale doc")
    data = doc.tobytes()
    h = hashlib.sha256(data).hexdigest()
    pdf_cache.write_pdf(data, h)

    # insert an old-version row directly
    db_conn.execute(
        "INSERT INTO pdf.document_version VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (50, 1, "u", "2024-01-01", h, 1, "pymupdf4llm", "0.0-old", "oldcfg",
         "2024-01-02", "old", [0], ["text"], "complete", 3, 3.0, 0.0, "da", 1, False))
    stale = list_stale_versions(db_conn)
    assert 50 in list(stale["file_id"])

    # re-extract with network disabled (no requests module usage at all)
    import document_extraction.download_worker as dw
    def boom(*a, **k):
        raise AssertionError("network used during re-extraction")
    monkeypatch.setattr(dw.requests, "get", boom)
    w = ExtractionWorker(db=db_conn, cache_dir=str(tmp_path))
    w.process_one(file_id=50, document_id=1, source_url="u", date_modified="2024-01-01", content_hash=h)
    n = db_conn.query("select count(*) c from pdf.document_version where file_id=50")["c"][0]
    assert n == 2  # old row kept, new row appended (FR-011)


def test_appends_new_version(db_conn, tmp_path):
    from document_extraction import pdf_cache
    from document_extraction.extraction_worker import ExtractionWorker
    import pymupdf
    pdf_cache.CACHE_DIR = str(tmp_path)
    doc = pymupdf.open()
    doc.new_page().insert_text((72, 72), "v2")
    data = doc.tobytes()
    h = hashlib.sha256(data).hexdigest()
    pdf_cache.write_pdf(data, h)
    db_conn.execute(
        "INSERT INTO pdf.document_version VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (60, 1, "u", "2024-01-01", h, 1, "pymupdf4llm", "0.0-old", "oldcfg",
         "2024-01-02", "old", [0], ["text"], "complete", 3, 3.0, 0.0, "da", 1, False))
    w = ExtractionWorker(db=db_conn, cache_dir=str(tmp_path))
    w.process_one(file_id=60, document_id=1, source_url="u", date_modified="2024-01-01", content_hash=h)
    rows = db_conn.query("select extractor_version from pdf.document_version where file_id=60 order by extracted_at")
    assert list(rows["extractor_version"]) == ["0.0-old", "2.2"]
