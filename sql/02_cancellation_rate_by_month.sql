-- Question: what share of product sales value was cancelled each month?
-- NULL rate = nothing sold that month (a rate of 0/0 isn't 0%).
SELECT year_month, product_sales_gbp, cancellations_gbp, cancellation_rate
FROM main_marts.mart_sales_monthly
WHERE product_sales_gbp <> 0
ORDER BY year_month;
