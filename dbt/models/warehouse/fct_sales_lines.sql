-- Grain: one row per line of the latest valid version of an invoice.
-- Same grain as stg_sales_lines: the joins below must never add or drop
-- rows (checked by assert_fct_sales_lines_reconciles_with_staging).
--
-- Money rules (ADR 0010):
--   * amounts stay exact DECIMAL(18,3); nothing is rounded per line.
--     Reports round TOTALS to pence, once, at the end.
--   * every line gets exactly one line_category, and its amount goes into
--     exactly one measure column, so the measures always add up to line_amount.
--     service_charge_amount holds charges AND refunds of charges (net).
--   * cancellations count on the date they happened (they have no link
--     to the sale they cancel), as negative amounts.
with lines as (
    select * from {{ ref('stg_sales_lines') }}
),

categorized as (
    -- The DOCUMENT type (invoice prefix: sale, cancellation, adjustment) and
    -- the LINE type (what the stock code is, from dim_product) answer
    -- different questions; the category combines them (ADR 0015). A C
    -- invoice makes a product line a cancellation, a service line a refund
    -- of that charge, and leaves a fee a fee.
    select
        l.*,
        p.line_type,
        case
            when l.invoice_type = 'adjustment' or p.line_type = 'bad_debt' then 'adjustment'
            when p.line_type in ('fee', 'gift_voucher', 'unclassified', 'discount') then p.line_type
            when p.line_type = 'manual' then 'manual_adjustment'
            when p.line_type = 'service_charge' then
                case when l.invoice_type = 'cancellation' or l.quantity < 0 then 'service_refund' else 'service_charge' end
            when l.invoice_type = 'cancellation' then 'cancellation'
            when l.quantity < 0 then 'stock_adjustment'
            else 'product_sale'
        end as line_category
    from lines as l
    join {{ ref('dim_product') }} as p using (stock_code)
),

-- Reversed orders (ADR 0016): a product sale and a cancellation that is its
-- exact mirror image (same customer, stock code, quantity and price), at
-- most 60 minutes later. That's an order undone (a mistake, a duplicate),
-- not a customer returning goods. Narrow on purpose: anything less exact
-- stays an ordinary cancellation, because matching looser would be a guess.
-- One-to-one: each cancellation takes its nearest sale, then each sale keeps
-- its nearest cancellation (a cancellation that loses stays unmatched).
reversal_sales as (
    select source_row_id, customer_id, stock_code, quantity, unit_price, invoice_ts_utc
    from categorized
    where line_category = 'product_sale' and customer_id is not null
),

reversal_cancellations as (
    select source_row_id, customer_id, stock_code, -quantity as quantity, unit_price, invoice_ts_utc
    from categorized
    where line_category = 'cancellation' and customer_id is not null
),

reversal_candidates as (
    select
        c.source_row_id as cancellation_id,
        s.source_row_id as sale_id,
        c.invoice_ts_utc - s.invoice_ts_utc as gap
    from reversal_cancellations as c
    join reversal_sales as s
      on c.customer_id = s.customer_id and c.stock_code = s.stock_code
     and c.quantity = s.quantity and c.unit_price = s.unit_price
     and c.invoice_ts_utc >= s.invoice_ts_utc
     and c.invoice_ts_utc <= s.invoice_ts_utc + interval 60 minute
),

reversal_pairs as (
    select * from (
        select * from reversal_candidates
        qualify row_number() over (partition by cancellation_id order by gap, sale_id) = 1
    )
    qualify row_number() over (partition by sale_id order by gap, cancellation_id) = 1
),

reversed_lines as (
    select sale_id as source_row_id from reversal_pairs
    union all
    select cancellation_id from reversal_pairs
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
    l.line_type,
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
    case when l.line_category in ('service_charge', 'service_refund') then l.line_amount else 0 end::decimal(18,3) as service_charge_amount,
    case when l.line_category = 'manual_adjustment' then l.line_amount else 0 end::decimal(18,3) as manual_adjustment_amount,
    case when l.line_category = 'discount' then l.line_amount else 0 end::decimal(18,3) as discount_amount,
    case when l.line_category = 'cancellation' then l.line_amount else 0 end::decimal(18,3) as cancellation_amount,
    case when l.line_category = 'adjustment' then l.line_amount else 0 end::decimal(18,3) as adjustment_amount,
    case when l.line_category = 'stock_adjustment' then l.line_amount else 0 end::decimal(18,3) as stock_adjustment_amount,
    -- not in net sales (ADR 0015): costs, stored value, and codes nobody has classified yet
    case when l.line_category = 'fee' then l.line_amount else 0 end::decimal(18,3) as fee_amount,
    case when l.line_category = 'gift_voucher' then l.line_amount else 0 end::decimal(18,3) as gift_voucher_amount,
    case when l.line_category = 'unclassified' then l.line_amount else 0 end::decimal(18,3) as unclassified_amount,
    r.source_row_id is not null as is_reversed_order,
    l.has_customer,
    l.flags
from categorized as l
left join reversed_lines as r on r.source_row_id = l.source_row_id
left join {{ ref('dim_date') }} as d on d.calendar_date = l.invoice_date_local
left join {{ ref('dim_product') }} as p on p.stock_code = l.stock_code
left join {{ ref('dim_customer') }} as c
  on c.customer_id = l.customer_id
 and l.invoice_ts_utc >= c.valid_from
 and l.invoice_ts_utc < c.valid_to
