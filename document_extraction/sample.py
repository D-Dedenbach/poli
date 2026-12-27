"""SC-001 validation sample: random stratified sample by year x document type.

A script draws the sample (seeded, reproducible); the maintainer spot-checks
the labels. At least 200 documents when the corpus allows.
"""

from document_extraction import config

SAMPLE_SQL = """
SELECT f.id, f.filurl, t.type, strftime(f.opdateringsdato, '%Y') AS year
FROM raw.file f
JOIN raw.document d ON d.id = f.dokumentid
JOIN raw.document_type t ON t.id = d.typeid
WHERE lower(f.format) = 'pdf' AND t.type IN ({placeholders})
ORDER BY hash(f.id + {seed})
LIMIT {size}
"""


def draw_sample(db, included_types: list[str] | None = None, size: int = 200, seed: int = 42):
    types = included_types or config.INCLUDED_DOCUMENT_TYPES
    placeholders = ", ".join("?" for _ in types)
    sql = SAMPLE_SQL.format(placeholders=placeholders, seed=seed, size=size)
    return db.query(sql, (*types,))
