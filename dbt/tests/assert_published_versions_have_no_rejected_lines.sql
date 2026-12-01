-- Singular test across two sources (ADR 0008): a published invoice version
-- must be complete, so the file it comes from can't have rejected a line of
-- the same invoice. Returns any published line whose version is incomplete.
select
    s.invoice_no,
    s.source_file_sha256,
    r.source_record_number as rejected_record_number
from {{ ref('stg_sales_lines') }} as s
join {{ ref('stg_rejected_lines') }} as r
  on r.source_file_sha256 = s.source_file_sha256
 and split_part(r.line_key, '|', 1) = s.invoice_no
