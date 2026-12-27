-- Staging view over the append-only pdf.processing_attempt log (FR-018/019).
SELECT
    id
    , file_id
    , attempt_no
    , ts
    , status
    , error_type
    , http_status
    , duration_ms
FROM {{ source('pdf', 'processing_attempt') }}
