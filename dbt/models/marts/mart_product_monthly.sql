-- Grain: one row per product per month in which it had any line.
with f as (
    select f.*, d.year_month
    from {{ ref('fct_sales_lines') }} as f
    join {{ ref('dim_date') }} as d using (date_key)
)

select
    f.year_month,
    p.product_key,
    p.stock_code,
    p.description,
    p.product_category,
    cast(sum(f.sold_quantity) as bigint) as sold_quantity,
    cast(sum(f.cancelled_quantity) as bigint) as cancelled_quantity,
    {{ gbp('sum(f.product_sales_amount + f.service_charge_amount)') }} as gross_sales_gbp,
    {{ gbp('sum(f.cancellation_amount)') }} as cancellations_gbp,
    {{ gbp('sum(' ~ net_sales('f') ~ ')') }} as net_sales_gbp,
    -- cancelled units per unit sold in the same month (NULL when none sold)
    cast(round(sum(f.cancelled_quantity) / nullif(sum(f.sold_quantity), 0), 4) as decimal(9, 4)) as cancelled_per_sold,
    cast(sum({{ net_sales('f') }}) as decimal(18, 3)) as net_sales_exact
from f
join {{ ref('dim_product') }} as p using (product_key)
group by all
