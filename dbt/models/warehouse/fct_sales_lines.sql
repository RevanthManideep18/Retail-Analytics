-- Grain: one row per line of the latest valid version of an invoice.
-- Same grain as stg_sales_lines: the joins below must never add or drop
-- rows (checked by assert_fct_sales_lines_reconciles_with_staging).
--
-- Money rules (ADR 0010):
--   * amounts stay exact DECIMAL(18,3); nothing is rounded per line.
--     Reports round TOTALS to pence, once, at the end.
--   * every line gets exactly one line_category, and its amount goes into
--     exactly one measure column, so the measures always add up to line_amount.
--   * cancellations count on the date they happened (they have no link
--     to the sale they cancel), as negative amounts.
with lines as (
    select * from {{ ref('stg_sales_lines') }}
),

categorized as (
    select
        *,
        case
            when invoice_type = 'cancellation' then 'cancellation'
            when invoice_type = 'adjustment' then 'adjustment'
            when quantity < 0 then 'stock_adjustment'
            when product_category = 'non_product' then 'service_charge'
            else 'product_sale'
        end as line_category
    from lines
)

select
    l.line_key as sales_line_key,
    l.source_row_id,
    d.date_key,
    p.product_key,
    -- The customer version valid AT THE MOMENT OF THE SALE (point-in-time join).
    -- 'unknown' only for sales without a customer ID; a known customer with
    -- no matching version stays NULL, so the not_null test fails loudly.
    case when l.customer_id is null then 'unknown' else c.customer_key end as customer_key,
    l.customer_id,
    l.invoice_no,   -- degenerate dimension: an identifier with no table of its own
    l.invoice_type,
    l.line_category,
    l.invoice_ts_local,
    l.invoice_ts_utc,
    l.country,
    l.currency,
    l.quantity,
    l.unit_price,
    l.line_amount,
    case when l.line_category = 'product_sale' then l.quantity else 0 end as sold_quantity,
    case when l.line_category = 'cancellation' then -l.quantity else 0 end as cancelled_quantity,
    case when l.line_category = 'product_sale' then l.line_amount else 0 end::decimal(18,3) as product_sales_amount,
    case when l.line_category = 'service_charge' then l.line_amount else 0 end::decimal(18,3) as service_charge_amount,
    case when l.line_category = 'cancellation' then l.line_amount else 0 end::decimal(18,3) as cancellation_amount,
    case when l.line_category = 'adjustment' then l.line_amount else 0 end::decimal(18,3) as adjustment_amount,
    case when l.line_category = 'stock_adjustment' then l.line_amount else 0 end::decimal(18,3) as stock_adjustment_amount,
    l.has_customer,
    l.flags
from categorized as l
left join {{ ref('dim_date') }} as d on d.calendar_date = l.invoice_date_local
left join {{ ref('dim_product') }} as p on p.stock_code = l.stock_code
left join {{ ref('dim_customer') }} as c
  on c.customer_id = l.customer_id
 and l.invoice_ts_utc >= c.valid_from
 and l.invoice_ts_utc < c.valid_to
