-- Question: how many days per month had no sales at all?
-- Only possible because mart_sales_daily has a row for EVERY date.
SELECT year_month,
       count(*) AS days,
       count(*) FILTER (WHERE sale_invoices = 0) AS days_without_sales
FROM main_marts.mart_sales_daily
GROUP BY year_month
ORDER BY year_month;
