-- How many prices each retailer published per day, split into valid ones and each rejection
-- reason. Same grain as audit.daily_retailer_prices in dbt, which makes both comparable.
CREATE OR REFRESH MATERIALIZED VIEW gold.daily_retailer_prices
COMMENT 'Published prices by day, retailer and status.'
AS SELECT
  price_date,
  retailer_id,
  coalesce(rejection_reason, 'valid') AS price_status,
  count(*) AS price_rows,
  count(DISTINCT ean) AS products,
  count(DISTINCT struct(banner_id, store_id)) AS stores
FROM silver.prices_classified
GROUP BY price_date, retailer_id, coalesce(rejection_reason, 'valid');
