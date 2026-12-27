-- Staging view over the append-only pdf.document_version table (written by
-- document_extraction/). Current/superseded status is derived in app models;
-- nothing here ever updates the raw rows.
SELECT
    file_id
    , document_id
    , source_url
    , date_modified
    , content_hash
    , page_count
    , extractor_name
    , extractor_version
    , extractor_config_hash
    , extracted_at
    , raw_markdown
    , page_offsets
    , page_classes
    , status
    , char_count
    , chars_per_page
    , non_alpha_ratio
    , language
    , approx_token_count
    , suspect_encoding
FROM {{ source('pdf', 'document_version') }}
