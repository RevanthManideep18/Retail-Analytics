-- Two DIFFERENT values for the same customer and instant inside ONE file
-- can't be resolved by "newest file wins". Returns the conflicts.
select customer_id, effective_at_utc, ingestion_id, count(distinct (country, segment)) as different_values
from {{ ref('stg_customer_changes') }}
where len(reject_reasons) = 0
group by customer_id, effective_at_utc, ingestion_id
having count(distinct (country, segment)) > 1
