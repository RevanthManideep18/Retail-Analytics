-- Question: which PRODUCTS earn the most, after cancellations?
-- Service lines (postage, manual) are excluded: a single £4,999.99 manual
-- line would otherwise top the list. Units sold vs cancelled show why the
-- best-selling item by units (90007) is near the bottom by net sales.
SELECT stock_code, description,
       sum(sold_quantity) AS units_sold, sum(cancelled_quantity) AS units_cancelled,
       sum(net_sales_gbp) AS net_sales_gbp
FROM main_marts.mart_product_monthly
WHERE product_category = 'product'
GROUP BY ALL
ORDER BY net_sales_gbp DESC
LIMIT 5;
