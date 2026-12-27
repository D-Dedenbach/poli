"""Time-gated download worker (FR-002, FR-026).

Fetches PDFs from ft.dk at up to RATE_LIMIT_PER_SECOND requests per second,
only during allowed download windows, and caches raw bytes by content hash.
"""

import hashlib
import logging
import time

import requests

from document_extraction import config, time_utils
from document_extraction.pdf_cache import write_pdf
from document_extraction.rate_handling import rate_limit

logger = logging.getLogger("document_extraction.download")


class DownloadWorker:
    def __init__(self, db, cache_dir: str | None = None):
        self.db = db
        if cache_dir:
            import document_extraction.pdf_cache as pdf_cache
            pdf_cache.CACHE_DIR = cache_dir

    @rate_limit(max_per_second=config.RATE_LIMIT_PER_SECOND)
    def _get(self, url: str) -> requests.Response:
        return requests.get(url, timeout=60)

    def fetch(self, url: str) -> str:
        """Download one PDF and cache it. Returns the content hash."""
        logger.info("fetch start url=%s", url)
        resp = self._get(url)
        resp.raise_for_status()
        data = resp.content
        if not data.startswith(b"%PDF"):
            logger.warning("not_a_pdf url=%s", url)
            raise ValueError("not_a_pdf")
        h = write_pdf(data, hashlib.sha256(data).hexdigest())
        logger.info("cached pdf url=%s sha256=%s bytes=%d", url, h[:12], len(data))
        return h

    def fetch_if_allowed(self, url: str) -> str | None:
        """Fetch only if inside an allowed download window (FR-026)."""
        if config.DOWNLOAD_WINDOWS_ENABLED and not time_utils.is_allowed_download_window():
            logger.info("download window closed, skipping url=%s", url)
            return None
        return self.fetch(url)

    def run_once(self, urls: list[str]) -> list[str]:
        """Fetch as many URLs as the current window allows. Returns hashes."""
        hashes = []
        for url in urls:
            h = self.fetch_if_allowed(url)
            if h is not None:
                hashes.append(h)
        return hashes

    def fetch_with_retry(self, url: str) -> str:
        """Fetch with retry policy (FR-003/004/005).

        Transient errors (timeout, 5xx, 429) are retried with exponential
        backoff + jitter, honouring Retry-After, up to MAX_ATTEMPTS.
        Permanent errors (404/410, non-PDF, corrupt/encrypted) are not retried.
        """
        import random

        import requests

        last_exc: Exception | None = None
        for attempt in range(1, config.MAX_ATTEMPTS + 1):
            logger.info("fetch_with_retry url=%s attempt=%d/%d", url, attempt, config.MAX_ATTEMPTS)
            try:
                return self.fetch(url)
            except requests.HTTPError as e:
                status = getattr(e.response, "status_code", None) if e.response is not None else None
                if status in (404, 410) or (status is not None and 400 <= status < 500 and status != 429):
                    raise  # permanent (FR-004)
                last_exc = e
            except ValueError as e:
                if str(e) == "not_a_pdf":
                    raise  # permanent (FR-004)
                raise
            except (requests.Timeout, requests.ConnectionError) as e:
                last_exc = e
            # transient: backoff with jitter, honouring Retry-After
            retry_after = 0.0
            if last_exc is not None and isinstance(last_exc, requests.HTTPError) and last_exc.response is not None:
                retry_after = float(last_exc.response.headers.get("Retry-After", 0) or 0)
            delay = max(retry_after, (2 ** (attempt - 1)) * 0.5 + random.uniform(0, 0.5))
            if attempt < config.MAX_ATTEMPTS:
                logger.info("transient failure url=%s backoff=%.1fs", url, delay)
                time.sleep(delay + config.RETRY_COOLDOWN_SECONDS)  # FR-005 cooldown
        logger.error("failed_permanent url=%s attempts=%d", url, config.MAX_ATTEMPTS)
        raise Exception(f"failed_permanent after {config.MAX_ATTEMPTS} attempts: {last_exc}")
