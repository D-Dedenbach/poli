"""Continuous extraction worker (FR-024): one document at a time, 24/7.

Reads cached PDFs, extracts with pymupdf4llm, and appends version + attempt
rows atomically. Skips (no-op) when the idempotency key already exists.
"""

import datetime
import logging
import time

from document_extraction import config
from document_extraction.extractor import extract_pdf_bytes
from document_extraction.pdf_cache import read_pdf
from document_extraction.storage import store_result

logger = logging.getLogger("document_extraction.extraction")


class ExtractionWorker:
    def __init__(self, db, cache_dir: str | None = None):
        self.db = db
        if cache_dir:
            import document_extraction.pdf_cache as pdf_cache
            pdf_cache.CACHE_DIR = cache_dir

    def process_one(self, file_id: int, document_id: int, source_url: str,
                    date_modified: str, content_hash: str):
        """Process one cached PDF. Returns (start, end) interval, or None if skipped."""
        from document_extraction.extractor import _config_hash
        exists = self.db.query(
            "SELECT 1 FROM pdf.document_version WHERE file_id=? AND content_hash=? "
            "AND extractor_name=? AND extractor_version=? AND extractor_config_hash=?",
            (file_id, content_hash, config.EXTRACTOR_NAME, config.EXTRACTOR_VERSION, _config_hash()),
        )
        if len(exists) > 0:
            logger.info("skip existing file_id=%s hash=%s (idempotent no-op)", file_id, content_hash[:12])
            return None  # idempotent no-op (FR-011)
        start = time.time()
        logger.info("extract start file_id=%s hash=%s", file_id, content_hash[:12])
        data = read_pdf(content_hash)
        result = extract_pdf_bytes(data)
        logger.info("extract done file_id=%s pages=%d status=%s", file_id, result["page_count"], result["status"])
        version = {
            "file_id": file_id,
            "document_id": document_id,
            "source_url": source_url,
            "date_modified": date_modified,
            "content_hash": content_hash,
            "page_count": result["page_count"],
            "extractor_name": result["extractor_name"],
            "extractor_version": result["extractor_version"],
            "extractor_config_hash": result["extractor_config_hash"],
            "extracted_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "raw_markdown": result["raw_markdown"],
            "page_offsets": result["page_offsets"],
            "page_classes": result["page_classes"],
            "status": result["status"],
            "char_count": result["char_count"],
            "chars_per_page": result["chars_per_page"],
            "non_alpha_ratio": result["non_alpha_ratio"],
            "language": result["language"],
            "approx_token_count": result["approx_token_count"],
            "suspect_encoding": result["suspect_encoding"],
        }
        if result["status"] == "complete":
            status, error_type = "success", None
        elif result["status"] == "partial":
            status, error_type = "partial", None
        else:  # no_text: not retried on a plain schedule (FR-015)
            status, error_type = "failed_permanent", "no_text_scanned"
        attempt = {
            "file_id": file_id, "attempt_no": 1, "status": status,
            "error_type": error_type, "http_status": 200,
            "duration_ms": int((time.time() - start) * 1000),
        }
        store_result(self.db, version, attempt)  # atomic (FR-021)
        logger.info("stored file_id=%s status=%s duration_ms=%d", file_id, status, attempt["duration_ms"])
        return (start, time.time())
