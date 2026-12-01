-- Reconciliation between the fact and every mart, on EXACT (unrounded)
-- totals: each mart must add up to the same net sales as the fact. A
-- missing month, a fan-out or a different net-sales definition shows up
-- here. Returns one row per mart that disagrees.
with fact as (
    select
        sum({{ net_sales() }}) as net_sales,
        sum(line_amount) as all_lines,
        sum({{ net_sales() }}) filter (where customer_id is not null) as known_customer_net_sales,
        count(distinct customer_id) as customers
    from {{ ref('fct_sales_lines') }}
),

marts as (
    select 'mart_sales_daily' as mart, sum(net_sales_exact) as net_sales, null::decimal(38, 3) as all_lines, null::bigint as customers
    from {{ ref('mart_sales_daily') }}
    union all
    select 'mart_sales_monthly', sum(net_sales_exact), sum(all_lines_exact), null
    from {{ ref('mart_sales_monthly') }}
    union all
    select 'mart_product_monthly', sum(net_sales_exact), null, null
    from {{ ref('mart_product_monthly') }}
    union all
    select 'mart_customer_summary', sum(net_sales_exact), null, count(*)
    from {{ ref('mart_customer_summary') }}
)

select m.mart, m.net_sales as mart_net_sales, f.net_sales as fact_net_sales
from marts as m, fact as f
where (m.mart = 'mart_customer_summary' and (m.net_sales <> f.known_customer_net_sales or m.customers <> f.customers))
   or (m.mart <> 'mart_customer_summary' and m.net_sales <> f.net_sales)
   or (m.all_lines is not null and m.all_lines <> f.all_lines)
