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
--
-- line_type (ADR 0015): what kind of line the code is. Decided in order:
--   1. the reviewed reference (seed stock_code_reference; exact match beats
--      prefix, a longer prefix beats a shorter one),
--   2. the standard product shape (5 digits + up to 2 letters) → product,
--   3. otherwise 'unclassified': never guessed, kept out of net sales.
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
),

code_reference as (
    select * from {{ ref('stock_code_reference') }}
),

classified as (
    select
        p.stock_code,
        arg_max(r.line_type, case when r.match_type = 'exact' then 1000 else length(r.stock_code) end) as line_type
    from products as p
    join code_reference as r
      on (r.match_type = 'exact' and p.stock_code = r.stock_code)
      or (r.match_type = 'prefix' and starts_with(p.stock_code, r.stock_code))
    group by p.stock_code
)

select
    left(md5(p.stock_code), 16) as product_key,
    p.stock_code,
    c.description,
    p.product_category,
    case
        when k.line_type is not null then k.line_type
        when regexp_full_match(p.stock_code, '[0-9]{5}[A-Z]{0,2}') then 'product'
        else 'unclassified'
    end as line_type,
    case
        when k.line_type is not null then 'reference'
        when regexp_full_match(p.stock_code, '[0-9]{5}[A-Z]{0,2}') then 'standard_code'
        else 'not_classified'
    end as classified_by,
    coalesce(c.description_variants, 0) as description_variants,
    p.first_seen_date,
    p.last_seen_date,
    p.line_count
from products as p
left join chosen as c using (stock_code)
left join classified as k using (stock_code)
