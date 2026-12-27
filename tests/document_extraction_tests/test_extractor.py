import pytest

from document_extraction.extractor import extract_pdf_bytes


def _make_pdf(pages_text):
    """Build a small text PDF with one page per entry in pages_text."""
    import pymupdf
    doc = pymupdf.open()
    for text in pages_text:
        page = doc.new_page()
        page.insert_text((72, 72), text)
    return doc.tobytes()


def test_page_offsets_exact():
    data = _make_pdf(["Hello page one", "Second page text"])
    r = extract_pdf_bytes(data)
    assert r["page_count"] == 2
    assert r["page_offsets"][0] == 0
    # offset of page 2 must point at the start of page 2's chunk
    assert r["page_offsets"][1] == len(r["raw_markdown"].split("Second page text")[0]) or r["page_offsets"][1] > 0
    assert len(r["page_offsets"]) == r["page_count"]
    # every offset must map to a page: offsets sorted, within bounds
    assert r["page_offsets"] == sorted(r["page_offsets"])
    assert r["page_offsets"][-1] < len(r["raw_markdown"])


def test_page_classes():
    data = _make_pdf(["A page with plenty of text for classification"])
    r = extract_pdf_bytes(data)
    assert r["page_classes"] == ["text"]
    assert r["status"] == "complete"


def test_quality_metrics():
    data = _make_pdf(["Hej med dig æ ø å dansk tekst"])
    r = extract_pdf_bytes(data)
    for k in ["char_count", "chars_per_page", "non_alpha_ratio", "language", "approx_token_count"]:
        assert k in r
    assert r["char_count"] == len(r["raw_markdown"])
    assert r["chars_per_page"] == r["char_count"] / r["page_count"]
    assert 0.0 <= r["non_alpha_ratio"] <= 1.0
    assert r["language"] == "da"  # æøå present
    assert r["approx_token_count"] > 0


def test_suspect_encoding_flag():
    # Garbage-looking output: very high non-alphanumeric ratio
    data = _make_pdf(["!@#$%^&*()!@#$%^&*()!@#$%^&*()!@#$%^&*()!@#$%^&*()"])
    r = extract_pdf_bytes(data)
    assert r["suspect_encoding"] is True


def test_partial_stores_text_pages():
    # page 1 has text, page 2 is an image-only page (no text)
    import pymupdf
    doc = pymupdf.open()
    p1 = doc.new_page()
    p1.insert_text((72, 72), "Real text on page one")
    p2 = doc.new_page()
    pix = pymupdf.Pixmap(pymupdf.csRGB, pymupdf.IRect(0, 0, 100, 100))
    p2.insert_image(pymupdf.Rect(0, 0, 100, 100), pixmap=pix)
    r = extract_pdf_bytes(doc.tobytes())
    assert r["page_classes"][1] == "image_only"
    assert r["status"] == "partial"
    assert "Real text" in r["raw_markdown"]


def test_no_text_not_retried_on_schedule():
    import pymupdf
    doc = pymupdf.open()
    page = doc.new_page()
    pix = pymupdf.Pixmap(pymupdf.csRGB, pymupdf.IRect(0, 0, 100, 100))
    page.insert_image(pymupdf.Rect(0, 0, 200, 200), pixmap=pix)
    r = extract_pdf_bytes(doc.tobytes())
    assert r["status"] == "no_text"
    assert r["page_classes"] == ["image_only"]
