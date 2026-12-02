-- Exception output (ADR 0015): every stock code nobody has classified yet,
-- with what someone needs to decide: description, how many lines, how much
-- money, and when it was seen. Empty when every code is classified. To fix a
-- row: add the code to seeds/stock_code_reference.csv with a reason.
select
    p.stock_code,
    p.description,
    count(*) as lines,
    count(distinct f.invoice_no) as invoices,
    cast(sum(f.unclassified_amount) as decimal(18, 3)) as amount_exact,
    min(f.invoice_ts_local) as first_seen,
    max(f.invoice_ts_local) as last_seen
from {{ ref('fct_sales_lines') }} as f
join {{ ref('dim_product') }} as p using (product_key)
where f.line_category = 'unclassified'
group by p.stock_code, p.description
