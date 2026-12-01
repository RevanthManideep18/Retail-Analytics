-- Grain: one row per VERSION of a customer's tracked attributes
-- (country, segment): SCD Type 2. ADR 0011.
--
-- Built from the WHOLE change history on every run, so late, out-of-order
-- and corrected events land in the right place without special cases.
-- Intervals are half-open in UTC: valid_from <= instant < valid_to.
with changes as (
    select * from {{ ref('stg_customer_changes') }}
    where len(reject_reasons) = 0
),

-- 1. A re-sent identical event counts once.
events as (
    select customer_id, effective_at_utc, country, segment, max(file_rank) as file_rank
    from changes
    group by all
),

-- 2. Same customer and instant but different values: the newest file wins
--    (it's a correction). Two different values in ONE file can't be
--    resolved; assert_no_conflicting_customer_changes_in_one_file fails then.
resolved as (
    select
        customer_id,
        effective_at_utc,
        arg_max(country, file_rank) as country,
        arg_max(segment, file_rank) as segment
    from events
    group by customer_id, effective_at_utc
),

-- 3. A "change" to the same values isn't a new version.
compared as (
    select
        *,
        lag(country) over w as previous_country,
        lag(segment) over w as previous_segment,
        row_number() over w as event_number
    from resolved
    window w as (partition by customer_id order by effective_at_utc)
),

real_changes as (
    select customer_id, effective_at_utc, country, segment
    from compared
    where event_number = 1
       or country is distinct from previous_country
       or segment is distinct from previous_segment
),

recorded as (
    select
        customer_id,
        country,
        segment,
        effective_at_utc as recorded_effective_at,
        effective_at_utc as valid_from,
        coalesce(lead(effective_at_utc) over w, timestamptz '9999-12-31 00:00:00+00') as valid_to,
        false as is_not_yet_known,
        false as is_inferred
    from real_changes
    window w as (partition by customer_id order by effective_at_utc)
),

-- 4. Before a customer's first record, their attributes are NOT KNOWN: we
--    don't pretend the first record was always true. A "not yet known"
--    version keeps the customer's identity (so per-customer reports still
--    work) with unknown attributes, from 1900 to the first record.
not_yet_known as (
    select
        customer_id,
        null as country,
        'unknown' as segment,
        null::timestamptz as recorded_effective_at,
        timestamptz '1900-01-01 00:00:00+00' as valid_from,
        min(valid_from) as valid_to,
        true as is_not_yet_known,
        false as is_inferred
    from recorded
    group by customer_id
),

versions as (
    select * from not_yet_known
    union all
    select * from recorded
),

-- 5. Customers who buy but never appear in the feed: one inferred version
--    with unknown attributes, so their sales still join.
inferred as (
    select distinct customer_id from {{ ref('stg_sales_lines') }} where customer_id is not null
    except
    select customer_id from versions
),

all_versions as (
    select * from versions
    union all
    select
        customer_id, null as country, 'unknown' as segment, null as recorded_effective_at,
        timestamptz '1900-01-01 00:00:00+00', timestamptz '9999-12-31 00:00:00+00', false, true
    from inferred
)

select
    left(md5(customer_id || '|' || strftime(valid_from, '%Y-%m-%dT%H:%M:%S')), 16) as customer_key,
    customer_id,
    country,
    segment,
    valid_from,
    valid_to,
    recorded_effective_at,
    cast(row_number() over (partition by customer_id order by valid_from) as integer) as version_number,
    valid_to = timestamptz '9999-12-31 00:00:00+00' as is_current,
    is_not_yet_known,
    is_inferred,
    false as is_unknown_member
from all_versions

union all

-- 6. One "unknown customer" row for sales without a customer ID.
select
    'unknown', null, null, 'unknown',
    timestamptz '1900-01-01 00:00:00+00', timestamptz '9999-12-31 00:00:00+00',
    null, 1, true, false, false, true
