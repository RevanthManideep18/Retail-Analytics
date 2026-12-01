{{ config(severity='warn') }}
-- Sales matched to a customer's "not yet known" version: made before the
-- feed's first record for that customer, so their attributes are unknown.
-- Expected in the fixture (90011's December purchases); worth watching.
select f.customer_id, f.invoice_no, f.invoice_ts_utc
from {{ ref('fct_sales_lines') }} as f
join {{ ref('dim_customer') }} as c using (customer_key)
where c.is_not_yet_known
