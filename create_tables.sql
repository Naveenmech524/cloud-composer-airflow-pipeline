-- Use an isolated project; replace YOUR_PROJECT_ID and choose a matching location.
CREATE SCHEMA IF NOT EXISTS `YOUR_PROJECT_ID.composer_portfolio_demo` OPTIONS(location='US');
CREATE TABLE IF NOT EXISTS `YOUR_PROJECT_ID.composer_portfolio_demo.daily_sales` (
  order_id STRING NOT NULL,
  customer_id STRING NOT NULL,
  order_date DATE NOT NULL,
  quantity INT64 NOT NULL,
  unit_price_cents INT64 NOT NULL,
  status STRING NOT NULL,
  revenue_cents INT64 NOT NULL
)
PARTITION BY order_date
CLUSTER BY customer_id;
