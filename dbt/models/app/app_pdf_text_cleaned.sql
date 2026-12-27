-- Cleaned document text for downstream LLM/NLP/chat consumers (FR-007).
-- Cleaning operates per page (split on raw page_offsets), fixes hyphenation
-- and soft hyphens, removes standalone page-number lines, and recomputes
-- page_offsets on the cleaned text so page citations stay correct (FR-008).
-- Current version per file_id = latest extracted_at (FR-011).
WITH current_version AS (
    SELECT *
    FROM {{ ref('stg_pdf_document_version') }}
    QUALIFY row_number() OVER (PARTITION BY file_id ORDER BY extracted_at DESC) = 1
),
page_chunks AS (
    SELECT
        v.file_id,
        p.page_no,
        substr(
            v.raw_markdown,
            v.page_offsets[p.page_no] + 1,
            CASE
                WHEN p.page_no < v.page_count
                THEN v.page_offsets[p.page_no + 1] - v.page_offsets[p.page_no]
                ELSE length(v.raw_markdown) - v.page_offsets[p.page_no] + 1
            END
        ) AS page_text
    FROM current_version v
    JOIN (SELECT file_id, unnest(generate_series(1, page_count)) AS page_no
          FROM current_version) p ON p.file_id = v.file_id
),
cleaned_pages AS (
    SELECT
        file_id,
        page_no,
        regexp_replace(
            regexp_replace(
                regexp_replace(page_text, '[­‐]\s*', '', 'g'),  -- soft hyphen (U+00AD) and hyphen (U+2010)
                '([a-zæøå])-\n([a-zæøå])', '\1\2', 'g'
            ),
            '^[0-9]+\s*$', '', 'gm'
        ) AS cleaned_text
    FROM page_chunks
),
agg AS (
    SELECT
        file_id,
        list(cleaned_text ORDER BY page_no) AS texts,
        list(page_no ORDER BY page_no) AS page_nos
    FROM cleaned_pages
    GROUP BY file_id
)
SELECT
    v.file_id,
    v.document_id,
    v.source_url,
    v.content_hash,
    v.status,
    v.page_count,
    array_to_string(a.texts, chr(10)) AS cleaned_markdown,
    -- recomputed page offsets on the cleaned text (cumulative lengths, first = 0)
    (SELECT array_agg(cum) FROM (
        SELECT COALESCE((sum(length(t) + 1) OVER (ORDER BY rn ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING))::BIGINT, 0) AS cum
        FROM (SELECT row_number() OVER (ORDER BY page_no) AS rn, cleaned_text AS t
              FROM cleaned_pages cp2 WHERE cp2.file_id = v.file_id) s
    )) AS page_offsets,
    v.page_classes,
    v.suspect_encoding,
    v.language,
    v.approx_token_count
FROM current_version v
JOIN agg a ON a.file_id = v.file_id
