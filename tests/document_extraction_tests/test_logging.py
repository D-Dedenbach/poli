def test_all_attempts_logged_with_fields(db_conn):
    from document_extraction.storage import store_result, ensure_schema
    ensure_schema(db_conn)
    version = dict(file_id=1, document_id=1, source_url="u", date_modified="2024-01-01",
                   content_hash="a" * 64, page_count=1, extractor_name="pymupdf4llm",
                   extractor_version="2.2", extractor_config_hash="b" * 64,
                   extracted_at="2024-01-02", raw_markdown="x", page_offsets=[0],
                   page_classes=["text"], status="complete", char_count=1,
                   chars_per_page=1.0, non_alpha_ratio=0.0, language="da",
                   approx_token_count=1, suspect_encoding=False)
    attempt = dict(file_id=1, attempt_no=1, status="failed_transient",
                  error_type="http_5xx", http_status=500, duration_ms=10)
    store_result(db_conn, version, attempt)
    rows = db_conn.query(
        "select file_id, attempt_no, ts, status, error_type, http_status, duration_ms "
        "from pdf.processing_attempt")
    assert len(rows) == 1
    r = rows.iloc[0]
    for c in ["file_id", "attempt_no", "ts", "status", "error_type", "http_status", "duration_ms"]:
        assert r[c] is not None, f"missing {c}"
    assert r["error_type"] == "http_5xx"
