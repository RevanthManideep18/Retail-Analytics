-- Every customer has exactly one current version.
select customer_id, count(*) filter (where is_current) as current_versions
from {{ ref('dim_customer') }}
where not is_unknown_member
group by customer_id
having count(*) filter (where is_current) <> 1
