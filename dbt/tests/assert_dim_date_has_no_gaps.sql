-- dim_date must be a continuous calendar: as many rows as days between its
-- first and last date. A gap would make "sales per day" silently skip days.
select min(calendar_date) as first_day, max(calendar_date) as last_day, count(*) as days
from {{ ref('dim_date') }}
having count(*) <> date_diff('day', min(calendar_date), max(calendar_date)) + 1
