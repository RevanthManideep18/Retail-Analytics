-- Question: how much did we sell each month, after cancellations?
-- Months without sales appear as zeros (the date spine), not as gaps.
-- net_sales = product sales + service charges + cancellations (ADR 0012).
SELECT year_month, sale_invoices, customers, product_sales_gbp, service_charges_gbp,
       cancellations_gbp, net_sales_gbp
FROM main_marts.mart_sales_monthly
ORDER BY year_month;
