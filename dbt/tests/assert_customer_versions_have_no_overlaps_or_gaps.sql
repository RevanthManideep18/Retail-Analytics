-- SCD Type 2 integrity: each customer's versions must tile the timeline
-- exactly, from 1900 to 9999. An overlap would join one sale to two versions
-- (fan-out); a gap would leave a sale with no version. Returns bad versions.
with ordered as (
    select
        customer_id,
        version_number,
        valid_from,
        valid_to,
        lead(valid_from) over (partition by customer_id order by valid_from) as next_valid_from,
        row_number() over (partition by customer_id order by valid_from) as position,
        count(*) over (partition by customer_id) as versions
    from {{ ref('dim_customer') }}
    where not is_unknown_member
)

select *
from ordered
where (position < versions and valid_to <> next_valid_from)                       -- overlap or gap
   or (position = 1 and valid_from <> timestamptz '1900-01-01 00:00:00+00')       -- uncovered start
   or (position = versions and valid_to <> timestamptz '9999-12-31 00:00:00+00')  -- uncovered end
   or version_number <> position
