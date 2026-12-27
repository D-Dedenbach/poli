"""Per-page PDF -> Markdown extraction with pymupdf4llm (FR-006/008/013/016/017).

Raw extractor output is stored unmodified (constitution Principle III);
cleaning happens in dbt. Page boundaries are preserved via page_offsets.
"""

import hashlib

import pymupdf
import pymupdf4llm

from document_extraction import config

LOW_TEXT_THRESHOLD = 20          # chars per page below which a page is low_text
SUSPECT_NON_ALPHA_RATIO = 0.30  # FR-017: garbage-looking output threshold
DANISH_CHARS = set("æøåÆØÅ")


def extract_pdf_bytes(data: bytes) -> dict:
    """Extract a PDF (given as bytes) into a document-version field dict."""
    doc = pymupdf.open(stream=data, filetype="pdf")
    chunks = pymupdf4llm.to_markdown(
        doc, page_chunks=True,
        disable_ocr=True,  # OCR out of scope (spec Out of Scope)
    )
    texts = [c["text"] for c in chunks]
    page_classes = [_classify_page(t) for t in texts]
    page_offsets = []
    raw = ""
    pos = 0
    for t in texts:
        page_offsets.append(pos)
        raw += t
        if not t.endswith("\n"):
            raw += "\n"
        pos = len(raw)

    status = _doc_status(page_classes)
    char_count = len(raw)
    non_alpha_ratio = _non_alpha_ratio(raw)
    language = _detect_language(raw)
    return {
        "page_count": len(texts),
        "raw_markdown": raw,
        "page_offsets": page_offsets,
        "page_classes": page_classes,
        "status": status,
        "char_count": char_count,
        "chars_per_page": char_count / max(len(texts), 1),
        "non_alpha_ratio": non_alpha_ratio,
        "language": language,
        "approx_token_count": char_count // 4,
        "suspect_encoding": non_alpha_ratio > SUSPECT_NON_ALPHA_RATIO or language == "und",
        "extractor_name": config.EXTRACTOR_NAME,
        "extractor_version": config.EXTRACTOR_VERSION,
        "extractor_config_hash": _config_hash(),
    }


def _classify_page(text: str) -> str:
    n = len(text.strip())
    if n == 0:
        return "image_only"
    if n < LOW_TEXT_THRESHOLD:
        return "low_text"
    return "text"


def _doc_status(page_classes: list[str]) -> str:
    if all(c == "image_only" for c in page_classes):
        return "no_text"
    if any(c in ("image_only", "low_text") for c in page_classes):
        return "partial"
    return "complete"


def _non_alpha_ratio(text: str) -> float:
    if not text:
        return 0.0
    non_alpha = sum(1 for ch in text if not ch.isalpha() and not ch.isspace())
    return non_alpha / len(text)


def _detect_language(text: str) -> str:
    if any(ch in DANISH_CHARS for ch in text):
        return "da"
    return "und"


def _config_hash() -> str:
    cfg = f"{LOW_TEXT_THRESHOLD}:{SUSPECT_NON_ALPHA_RATIO}:{config.EXTRACTOR_VERSION}"
    return hashlib.sha256(cfg.encode()).hexdigest()
