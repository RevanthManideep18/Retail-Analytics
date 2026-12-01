-- Question: which customers changed country, and when?
-- Reads the SCD Type 2 history. Times are UTC instants.
SET TimeZone = 'UTC';
SELECT customer_id, version_number, country, segment,
       strftime(valid_from, '%Y-%m-%d %H:%M') AS valid_from_utc,
       strftime(valid_to, '%Y-%m-%d %H:%M') AS valid_to_utc
FROM main_warehouse.dim_customer
WHERE customer_id IN (SELECT customer_id FROM main_marts.mart_customer_summary WHERE has_moved_country)
  AND NOT is_not_yet_known
ORDER BY customer_id, version_number;
