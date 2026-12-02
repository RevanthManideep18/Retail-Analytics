-- Grain: one row per calendar date, INCLUDING days without sales (zeros,
-- not missing rows). Money in pounds, rounded to pence once per total.
with f as (
    select * from {{ ref('fct_sales_lines') }}
)

select
    d.date_key,
    d.calendar_date,
    d.year_month,
    d.day_name,
    d.is_weekend,
    count(distinct f.invoice_no) filter (where f.invoice_type = 'sale' and f.line_category in ('product_sale', 'service_charge', 'manual_adjustment', 'discount')) as sale_invoices,
    count(distinct f.invoice_no) filter (where f.line_category = 'cancellation') as cancellation_invoices,
    {{ gbp('coalesce(sum(f.product_sales_amount), 0)') }} as product_sales_gbp,
    {{ gbp('coalesce(sum(f.cancellation_amount), 0)') }} as cancellations_gbp,
    {{ gbp('coalesce(sum(' ~ net_sales('f') ~ '), 0)') }} as net_sales_gbp,
    cast(coalesce(sum({{ net_sales('f') }}), 0) as decimal(18, 3)) as net_sales_exact
from {{ ref('dim_date') }} as d
left join f using (date_key)
group by all
