-- Singular test (Milestone 4 rule, checked from dbt): every invoice in the
-- current layer comes from exactly one source file. Returns offending invoices.
select
    invoice_no,
    count(distinct source_file_sha256) as versions
from {{ ref('stg_sales_lines') }}
group by invoice_no
having count(distinct source_file_sha256) > 1
