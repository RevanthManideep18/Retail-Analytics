-- Grain: one row per month of dim_date, INCLUDING months without sales.
-- The headline table: gross, cancellations, net, and what is excluded.
with f as (
    select f.*, d.year_month
    from {{ ref('fct_sales_lines') }} as f
    join {{ ref('dim_date') }} as d using (date_key)
),

months as (
    select year_month, count(*) as days_in_month
    from {{ ref('dim_date') }}
    group by year_month
),

totals as (
    select
        year_month,
        count(distinct date_key) filter (where line_category = 'product_sale') as days_with_sales,
        count(distinct invoice_no) filter (where invoice_type = 'sale' and line_category in ('product_sale', 'service_charge', 'manual_adjustment', 'discount')) as sale_invoices,
        count(distinct invoice_no) filter (where line_category = 'cancellation') as cancellation_invoices,
        -- customers are counted by customer_id, NOT customer_key: a customer
        -- who moved has two keys but is one customer
        count(distinct customer_id) as customers,
        count(*) filter (where customer_id is null) as lines_without_customer,
        sum(product_sales_amount) as product_sales,
        sum(service_charge_amount) as service_charges,
        sum(manual_adjustment_amount) as manual_adjustments,
        sum(discount_amount) as discounts,
        sum(product_sales_amount) filter (where is_reversed_order) as reversed_sales,
        sum(cancellation_amount) filter (where is_reversed_order) as reversed_cancellations,
        sum(cancellation_amount) as cancellations,
        sum({{ net_sales() }}) as net_sales,
        sum(adjustment_amount) as adjustments,
        sum(fee_amount) as fees,
        sum(gift_voucher_amount) as gift_vouchers,
        sum(unclassified_amount) as unclassified,
        sum({{ net_sales_after_bad_debt() }}) as net_after_bad_debt,
        sum(line_amount) as all_lines
    from f
    group by year_month
)

select
    m.year_month,
    m.days_in_month,
    coalesce(t.days_with_sales, 0) as days_with_sales,
    coalesce(t.sale_invoices, 0) as sale_invoices,
    coalesce(t.cancellation_invoices, 0) as cancellation_invoices,
    coalesce(t.customers, 0) as customers,
    coalesce(t.lines_without_customer, 0) as lines_without_customer,
    {{ gbp('coalesce(t.product_sales, 0)') }} as product_sales_gbp,
    {{ gbp('coalesce(t.service_charges, 0)') }} as service_charges_gbp,
    {{ gbp('coalesce(t.manual_adjustments, 0)') }} as manual_adjustments_gbp,
    {{ gbp('coalesce(t.discounts, 0)') }} as discounts_gbp,
    {{ gbp('coalesce(t.cancellations, 0)') }} as cancellations_gbp,
    {{ gbp('coalesce(t.net_sales, 0)') }} as net_sales_gbp,
    {{ gbp('coalesce(t.adjustments, 0)') }} as excluded_adjustments_gbp,
    {{ gbp('coalesce(t.net_after_bad_debt, 0)') }} as net_sales_after_bad_debt_gbp,
    -- outside net sales altogether (ADR 0015), shown so nothing disappears
    {{ gbp('coalesce(t.fees, 0)') }} as fees_gbp,
    {{ gbp('coalesce(t.gift_vouchers, 0)') }} as gift_vouchers_gbp,
    {{ gbp('coalesce(t.unclassified, 0)') }} as unclassified_gbp,
    -- share of product sales value that was cancelled: PRODUCT cancellations only (NULL when nothing sold)
    cast(round(-t.cancellations / nullif(t.product_sales, 0), 4) as decimal(9, 4)) as cancellation_rate,
    -- orders undone within the hour (ADR 0016): shown, and taken out of a second rate
    {{ gbp('coalesce(t.reversed_sales, 0)') }} as reversed_order_sales_gbp,
    cast(round(-(t.cancellations - coalesce(t.reversed_cancellations, 0))
               / nullif(t.product_sales - coalesce(t.reversed_sales, 0), 0), 4) as decimal(9, 4))
        as cancellation_rate_excl_reversed,
    -- exact (unrounded) totals, for reconciliation only
    cast(coalesce(t.net_sales, 0) as decimal(18, 3)) as net_sales_exact,
    cast(coalesce(t.all_lines, 0) as decimal(18, 3)) as all_lines_exact
from months as m
left join totals as t using (year_month)
