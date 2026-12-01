-- Grain: one row per stock code (upper-cased in Python staging).
--
-- A stock code can appear with several descriptions: typos, blanks, or
-- warehouse notes such as "damaged" on stock adjustments. Description rule
-- (ADR 0010):
--   1. the most frequent non-empty description on real sales
--      (sale invoice, quantity > 0, price > 0);
--   2. ties go to the description used most recently;
--   3. if the code was never really sold, the most frequent non-empty
--      description on any line; otherwise NULL.
-- The key is a hash of the stock code, so it stays the same when new
-- products arrive (a row_number() key would shift).
with lines as (
    select
        stock_code,
        product_category,
        description,
        invoice_ts_local,
        invoice_date_local,
        invoice_type = 'sale' and quantity > 0 and unit_price > 0 as is_real_sale
    from {{ ref('stg_sales_lines') }}
),

description_counts as (
    select
        stock_code,
        description,
        count(*) filter (where is_real_sale) as sale_uses,
        count(*) as all_uses,
        max(invoice_ts_local) as last_used
    from lines
    where description is not null
    group by stock_code, description
),

chosen as (
    select
        stock_code,
        arg_max(description, (sale_uses, all_uses, last_used)) as description,
        count(*) as description_variants
    from description_counts
    group by stock_code
),

products as (
    select
        stock_code,
        -- a code's category comes from its pattern, so it's the same on every line
        any_value(product_category) as product_category,
        min(invoice_date_local) as first_seen_date,
        max(invoice_date_local) as last_seen_date,
        count(*) as line_count
    from lines
    group by stock_code
)

select
    left(md5(p.stock_code), 16) as product_key,
    p.stock_code,
    c.description,
    p.product_category,
    coalesce(c.description_variants, 0) as description_variants,
    p.first_seen_date,
    p.last_seen_date,
    p.line_count
from products as p
left join chosen as c using (stock_code)
