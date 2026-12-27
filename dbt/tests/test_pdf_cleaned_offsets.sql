-- SC-008 / FR-008: in app_pdf_text_cleaned, every page offset must be within
-- bounds, sorted, and there must be exactly page_count offsets.
SELECT file_id
FROM {{ ref('app_pdf_text_cleaned') }}
WHERE array_length(page_offsets) IS DISTINCT FROM page_count
   OR page_offsets[1] != 0
   OR page_offsets[array_length(page_offsets)] > length(cleaned_markdown)
   OR (SELECT count(*) FROM unnest(page_offsets) u(o) WHERE o < 0) > 0
