-- Placeholder prices: one price repeated across many unrelated products that the retailer
-- sells at other prices. Same rule as int_sepa__placeholder_prices in dbt.
CREATE OR REFRESH MATERIALIZED VIEW silver.placeholder_prices
COMMENT 'Prices that a retailer repeats across unrelated products, one row per product.'
AS WITH product_prices AS (
  SELECT price_date, retailer_id, ean, list_price, count(*) AS stores
  FROM stg_prices
  WHERE list_price > 0
  GROUP BY price_date, retailer_id, ean, list_price
),

-- Compared within the retailer: some chains sell by the pack an EAN that others sell by the
-- unit.
retailer_medians AS (
  SELECT price_date, retailer_id, ean, median(list_price) AS median_list_price
  FROM stg_prices
  WHERE list_price > 0
  GROUP BY price_date, retailer_id, ean
),

compared AS (
  SELECT
    product_prices.*,
    CAST(product_prices.list_price AS DOUBLE)
      / CAST(retailer_medians.median_list_price AS DOUBLE) AS price_ratio
  FROM product_prices
  INNER JOIN retailer_medians
    ON product_prices.price_date = retailer_medians.price_date
    AND product_prices.retailer_id = retailer_medians.retailer_id
    AND product_prices.ean = retailer_medians.ean
),

placeholders AS (
  SELECT price_date, retailer_id, list_price
  FROM compared
  GROUP BY price_date, retailer_id, list_price
  HAVING count(*) >= ${placeholder_min_products}
    AND count_if(price_ratio > 1.5 OR price_ratio < 1 / 1.5D) >= 0.5 * count(*)
)

SELECT
  compared.price_date,
  compared.retailer_id,
  compared.ean,
  compared.list_price,
  compared.stores
FROM compared
INNER JOIN placeholders
  ON compared.price_date = placeholders.price_date
  AND compared.retailer_id = placeholders.retailer_id
  AND compared.list_price = placeholders.list_price
-- Products that really cost that much keep their price.
WHERE abs(compared.price_ratio - 1) > 0.05;
