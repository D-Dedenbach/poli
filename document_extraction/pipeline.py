"""Orchestrator for the streaming PDF ingest pipeline (feature 001).

Starts the time-gated download worker and the 24/7 extraction worker.
Exits non-zero if the database is unavailable at startup (FR-020).
"""

import sys

from document_extraction import config
from document_extraction.queue import build_fetch_queue
from document_extraction.storage import ensure_schema

DB_PATH = config.DB_PATH


def _connect_db():
    from utils.db_connection import DBConnection
    db = DBConnection(DB_PATH)
    db.connect()  # raises if unavailable
    return db


def list_stale_versions(db):
    """List document versions whose extractor_version is older than the configured
    current version (FR-012) — these are re-extracted from the cache without network."""
    from document_extraction import config as _c
    return db.query(
        "SELECT DISTINCT file_id, content_hash FROM pdf.document_version "
        "WHERE extractor_name = ? AND extractor_version != ?",
        (_c.EXTRACTOR_NAME, _c.EXTRACTOR_VERSION),
    )


def _configure_logging() -> None:
    """Verbose mode: INFO logs from both workers; otherwise WARNING only."""
    import logging
    level = logging.INFO if config.VERBOSE else logging.WARNING
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


def run_loop(db, download_worker, extraction_worker, stop_event, poll_interval: float = 5.0):
    """Main streaming loop: time-gated downloads + continuous sequential extraction.

    Each iteration: build the fetch queue, download pending PDFs if inside an
    allowed window (FR-026), then extract cached-but-unprocessed documents one
    at a time (FR-024). Runs until stop_event is set.
    """
    import logging
    import time as _time

    from document_extraction import time_utils  # noqa: F401

    logger = logging.getLogger("document_extraction.pipeline")
    while not stop_event.is_set():
        queue = build_fetch_queue(db)
        records = queue.to_dict("records") if hasattr(queue, "to_dict") else queue
        for row in records:
            if stop_event.is_set():
                break
            url = row["filurl"]
            file_id = row["id"]
            h = None
            try:
                # window-gated; permanent failures raise after no retries (FR-004)
                if config.DOWNLOAD_WINDOWS_ENABLED and not time_utils.is_allowed_download_window():
                    continue
                h = download_worker.fetch_with_retry(url)
            except Exception as e:
                # Known failure modes: log an attempt row and move on (FR-018/019).
                import requests as _rq
                status, error_type, http_status = "failed_permanent", "extractor_exception", None
                if isinstance(e, _rq.HTTPError) and e.response is not None:
                    http_status = e.response.status_code
                    error_type = "http_4xx" if 400 <= http_status < 500 else "http_5xx"
                elif isinstance(e, ValueError) and str(e) == "not_a_pdf":
                    error_type = "not_a_pdf"
                elif isinstance(e, (_rq.Timeout, _rq.ConnectionError)):
                    error_type = "network_timeout"
                elif "failed_permanent" in str(e):
                    error_type = "http_5xx"  # retries exhausted
                logger.warning("fetch failed file_id=%s url=%s error=%s", file_id, url, error_type)
                from document_extraction.storage import log_attempt
                log_attempt(db, {
                    "file_id": file_id, "attempt_no": 1, "status": status,
                    "error_type": error_type, "http_status": http_status, "duration_ms": 0,
                })
                continue
            if h is not None:
                extraction_worker.process_one(
                    file_id=file_id, document_id=row["dokumentid"],
                    source_url=url, date_modified=str(row["opdateringsdato"]),
                    content_hash=h,
                )
        if not stop_event.is_set():
            logger.debug("poll sleep %.1fs", poll_interval)
            stop_event.wait(poll_interval)


def main(argv: list[str] | None = None) -> int:
    argv = argv or []
    if "--verbose" in argv:
        config.VERBOSE = True
    _configure_logging()
    import logging
    import signal
    import threading

    from document_extraction.download_worker import DownloadWorker
    from document_extraction.extraction_worker import ExtractionWorker

    logger = logging.getLogger("document_extraction.pipeline")
    try:
        db = _connect_db()
    except Exception as e:
        logger.error("database unavailable at startup: %s", e)
        print(f"ERROR: database unavailable at startup: {e}", file=sys.stderr)
        return 2
    ensure_schema(db)
    logger.info("pipeline started: db ok, pdf schema ensured, verbose=%s", config.VERBOSE)

    stop_event = threading.Event()

    def _handle_signal(signum, frame):
        logger.info("received signal %s, stopping gracefully", signum)
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    download_worker = DownloadWorker(db=db)
    extraction_worker = ExtractionWorker(db=db)
    run_loop(db, download_worker, extraction_worker, stop_event)
    logger.info("pipeline stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
