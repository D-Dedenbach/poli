"""On-disk cache of raw PDF bytes, keyed by SHA-256 content hash (FR-012).

Cached files are written once and never modified (constitution Principle III).
They enable re-extraction with a newer extractor without re-downloading.
"""

import hashlib
import os
from pathlib import Path

from document_extraction import config

CACHE_DIR = config.PDF_CACHE_DIR


def cache_path(content_hash: str) -> Path:
    return Path(CACHE_DIR) / f"{content_hash}.pdf"


def write_pdf(data: bytes, content_hash: str | None = None) -> str:
    """Write raw PDF bytes to the cache. Returns the content hash.

    Idempotent: if the file already exists it is not rewritten.
    """
    if content_hash is None:
        content_hash = hashlib.sha256(data).hexdigest()
    path = cache_path(content_hash)
    if path.exists():
        return content_hash
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)  # atomic publish
    return content_hash


def read_pdf(content_hash: str) -> bytes:
    return cache_path(content_hash).read_bytes()


def has(content_hash: str) -> bool:
    return cache_path(content_hash).exists()
