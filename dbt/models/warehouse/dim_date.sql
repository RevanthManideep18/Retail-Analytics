-- Grain: one row per calendar date (UK business date).
-- Covers whole months from the first to the last month with sales, and
-- includes days WITHOUT sales, so reports can show zeros instead of gaps.
with bounds as (
    select
        date_trunc('month', min(invoice_date_local))::date as first_day,
        (date_trunc('month', max(invoice_date_local)) + interval 1 month - interval 1 day)::date as last_day
    from {{ ref('stg_sales_lines') }}
),

days as (
    select unnest(generate_series(first_day, last_day, interval 1 day))::date as calendar_date
    from bounds
)

select
    cast(strftime(calendar_date, '%Y%m%d') as integer) as date_key,
    calendar_date,
    cast(year(calendar_date) as integer) as year,
    cast(quarter(calendar_date) as integer) as quarter,
    cast(month(calendar_date) as integer) as month,
    strftime(calendar_date, '%B') as month_name,
    strftime(calendar_date, '%Y-%m') as year_month,
    cast(day(calendar_date) as integer) as day_of_month,
    cast(isodow(calendar_date) as integer) as iso_day_of_week,  -- 1 = Monday
    strftime(calendar_date, '%A') as day_name,
    isodow(calendar_date) in (6, 7) as is_weekend,
    cast(weekofyear(calendar_date) as integer) as iso_week,
    cast(yearweek(calendar_date) // 100 as integer) as iso_year
from days
