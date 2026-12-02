-- Question: net sales by customer segment, two ways.
--   as_was: the segment the customer had WHEN they bought (fact.customer_key)
--   as_is:  the segment they have NOW (current dim_customer version)
-- Both are correct: they answer different questions.
WITH f AS (
    SELECT *, product_sales_amount + service_charge_amount + manual_adjustment_amount + discount_amount
              + cancellation_amount AS net_sales
    FROM main_warehouse.fct_sales_lines
),
as_was AS (
    SELECT c.segment, sum(f.net_sales) AS amount
    FROM f JOIN main_warehouse.dim_customer c USING (customer_key)
    GROUP BY 1
),
as_is AS (
    SELECT coalesce(cur.segment, 'unknown') AS segment, sum(f.net_sales) AS amount
    FROM f LEFT JOIN main_warehouse.dim_customer cur
      ON cur.customer_id = f.customer_id AND cur.is_current
    GROUP BY 1
)
SELECT segment, round(as_was.amount, 2) AS as_was_gbp, round(as_is.amount, 2) AS as_is_gbp
FROM as_was FULL JOIN as_is USING (segment)
ORDER BY segment;
