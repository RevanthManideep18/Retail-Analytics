-- Staging model: one row per line of the latest valid version of an invoice.
-- dbt staging models stay thin: select, rename, cast, and a few simple
-- derived columns. Business rules (what counts as revenue...) come later.
with source as (
    select * from {{ source('current', 'sales_lines') }}
)

select
    source_row_id,
    source_file_sha256,
    source_record_number,
    ingestion_id,
    line_key,
    invoice_no,
    invoice_type,
    stock_code,
    product_category,
    description,
    quantity,
    unit_price,
    line_amount,
    currency,
    invoice_ts_local,
    invoice_ts_utc,
    invoice_date_local,
    strftime(invoice_date_local, '%Y-%m') as invoice_month,
    invoice_month as partition_month,  -- the folder name, checked against invoice_month in a test
    customer_id,
    country,
    flags,
    invoice_type = 'cancellation' as is_cancellation,
    product_category = 'product' as is_product,
    customer_id is not null as has_customer
from source
