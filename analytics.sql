-- Daily sales metrics (synthetic USD order data).
SELECT order_date, COUNT(*) AS orders, COUNTIF(status='COMPLETED') AS completed_orders,
       SUM(CAST(revenue_cents AS NUMERIC))/100 AS revenue_usd
FROM `YOUR_PROJECT_ID.composer_portfolio_demo.daily_sales`
GROUP BY order_date ORDER BY order_date;

-- Duplicate business-key check within each daily partition.
SELECT order_date, order_id, COUNT(*) AS copies
FROM `YOUR_PROJECT_ID.composer_portfolio_demo.daily_sales`
GROUP BY order_date, order_id HAVING COUNT(*)>1;

-- Invalid revenue check; should return zero rows.
SELECT * FROM `YOUR_PROJECT_ID.composer_portfolio_demo.daily_sales`
WHERE quantity<=0 OR unit_price_cents<=0
   OR status NOT IN ('COMPLETED','CANCELLED','RETURNED')
   OR revenue_cents!=IF(status='COMPLETED', quantity*unit_price_cents,0);
