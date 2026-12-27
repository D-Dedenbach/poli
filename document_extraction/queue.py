"""Fetch queue selection (FR-001, SC-002).

Selects PDFs whose document type is on the configured allowlist, ordered by
newest `opdateringsdato` first across all listed types; type rank breaks ties.
`format` casing in raw.file is inconsistent, so compare lower(format)='pdf'.
Files whose dokumentid has no matching raw.document row are never fetched.
"""

from document_extraction import config

QUEUE_SQL = """
SELECT f.id, f.dokumentid, f.filurl, f.opdateringsdato
FROM raw.file f
JOIN raw.document d ON d.id = f.dokumentid
JOIN raw.document_type t ON t.id = d.typeid
WHERE lower(f.format) = 'pdf'
  AND t.type IN ({placeholders})
ORDER BY f.opdateringsdato DESC,
         array_position(CAST(? AS VARCHAR[]), t.type) ASC
"""


def build_fetch_queue(db, included_types: list[str] | None = None):
    types = included_types or config.INCLUDED_DOCUMENT_TYPES
    placeholders = ", ".join("?" for _ in types)
    sql = QUEUE_SQL.format(placeholders=placeholders)
    return db.query(sql, (*types, list(types)))
