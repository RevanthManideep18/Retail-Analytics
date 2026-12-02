-- Grain: one row per known customer (customer_id), including inferred ones.
-- Attributes are the CURRENT version ("as is"); history lives in dim_customer.
with f as (
    select * from {{ ref('fct_sales_lines') }} where customer_id is not null
),

activity as (
    select
        customer_id,
        min(invoice_ts_utc) as first_purchase_at,
        max(invoice_ts_utc) as last_purchase_at,
        count(distinct invoice_no) filter (where invoice_type = 'sale' and line_category in ('product_sale', 'service_charge', 'manual_adjustment', 'discount')) as sale_invoices,
        count(distinct invoice_no) filter (where line_category = 'cancellation') as cancellation_invoices,
        sum({{ net_sales() }}) as net_sales,
        sum(cancellation_amount) as cancellations
    from f
    group by customer_id
),

history as (
    select
        customer_id,
        count(*) filter (where not is_not_yet_known) as recorded_versions,
        count(distinct country) filter (where not is_not_yet_known) as countries
    from {{ ref('dim_customer') }}
    where customer_id is not null
    group by customer_id
)

select
    a.customer_id,
    c.country as current_country,
    c.segment as current_segment,
    c.is_inferred,
    coalesce(h.recorded_versions, 0) as recorded_versions,
    coalesce(h.countries, 0) > 1 as has_moved_country,
    a.first_purchase_at,
    a.last_purchase_at,
    a.sale_invoices,
    a.cancellation_invoices,
    {{ gbp('a.net_sales') }} as net_sales_gbp,
    {{ gbp('a.cancellations') }} as cancellations_gbp,
    cast(a.net_sales as decimal(18, 3)) as net_sales_exact
from activity as a
join {{ ref('dim_customer') }} as c on c.customer_id = a.customer_id and c.is_current
left join history as h on h.customer_id = a.customer_id
