-- Reconciliation between layers: the fact must have exactly the rows and
-- money of staging. A join that matches two dimension rows ("fan-out")
-- duplicates lines; a join that matches none can drop them in an inner
-- join. Returns a row only if something differs.
with staging as (
    select count(*) as line_count, sum(line_amount) as amount, sum(quantity) as quantity
    from {{ ref('stg_sales_lines') }}
),

fact as (
    select count(*) as line_count, sum(line_amount) as amount, sum(quantity) as quantity
    from {{ ref('fct_sales_lines') }}
)

select
    staging.line_count as staging_lines, fact.line_count as fact_lines,
    staging.amount as staging_amount, fact.amount as fact_amount
from staging, fact
where staging.line_count <> fact.line_count
   or staging.amount <> fact.amount
   or staging.quantity <> fact.quantity
