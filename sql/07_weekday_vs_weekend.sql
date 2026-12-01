-- Question: do weekend days sell more or less than weekdays, per day?
-- Average per CALENDAR day: days without sales count as zero, so start
-- from the daily mart (every date), not from the fact (only days with sales).
SELECT CASE WHEN is_weekend THEN 'weekend' ELSE 'weekday' END AS day_type,
       count(*) AS days,
       sum(net_sales_gbp) AS net_sales_gbp,
       cast(round(avg(net_sales_gbp), 2) AS DECIMAL(18, 2)) AS avg_net_sales_per_day_gbp
FROM main_marts.mart_sales_daily
GROUP BY 1
ORDER BY 1;
