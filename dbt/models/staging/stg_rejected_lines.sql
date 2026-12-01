-- Staging model: one row per rejected record, with the raw text fields
-- pulled out of the JSON so they can be queried like columns.
with source as (
    select * from {{ source('staging', 'rejected_lines') }}
)

select
    source_row_id,
    source_file_sha256,
    source_record_number,
    ingestion_id,
    line_key,
    raw ->> 'InvoiceNo' as raw_invoice_no,
    raw ->> 'StockCode' as raw_stock_code,
    raw ->> 'Quantity' as raw_quantity,
    raw ->> 'InvoiceDate' as raw_invoice_date,
    raw ->> 'UnitPrice' as raw_unit_price,
    raw ->> 'CustomerID' as raw_customer_id,
    raw ->> 'Country' as raw_country,
    reasons,
    len(reasons) as reason_count
from source
