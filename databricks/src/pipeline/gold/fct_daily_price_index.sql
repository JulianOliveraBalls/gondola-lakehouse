-- Daily shelf price index by geography and category, base day = 100 (ADR 0002 §5): the
-- geometric mean of the price relatives (day / base) of every series, a product in a store.
-- Same formula as the price_index macro in dbt.
CREATE OR REFRESH MATERIALIZED VIEW gold.fct_daily_price_index (
  CONSTRAINT base_day_is_100 EXPECT (price_date <> base_date OR index_value = 100)
    ON VIOLATION FAIL UPDATE,
  CONSTRAINT plausible_index EXPECT (index_value BETWEEN 50 AND 200)
)
COMMENT 'Daily Jevons price index of the basket by geography and category.'
AS WITH unit_prices AS (
  SELECT
    prices.price_date,
    prices.retailer_id,
    prices.banner_id,
    prices.store_id,
    prices.ean,
    basket.basket_item,
    CAST(prices.list_price AS DOUBLE) / basket.package_quantity AS unit_price
  FROM silver.fct_daily_prices AS prices
  INNER JOIN silver.basket_products AS basket
    ON prices.ean = basket.ean
  WHERE prices.price_date >= DATE '${index_base_date}'
),

-- Only the series with a price on both days count.
relatives AS (
  SELECT
    current_prices.* EXCEPT (unit_price),
    ln(current_prices.unit_price / base_prices.unit_price) AS log_relative
  FROM unit_prices AS current_prices
  INNER JOIN unit_prices AS base_prices
    ON current_prices.retailer_id = base_prices.retailer_id
    AND current_prices.banner_id = base_prices.banner_id
    AND current_prices.store_id = base_prices.store_id
    AND current_prices.ean = base_prices.ean
    AND base_prices.price_date = DATE '${index_base_date}'
),

-- Mendoza is also part of Cuyo: it gets its own index because its CPI is a separate one.
store_geographies AS (
  SELECT
    retailer_id, banner_id, store_id, valid_from, valid_to,
    'region' AS geography_type,
    indec_region AS geography
  FROM silver.dim_stores
  WHERE indec_region IS NOT NULL
  UNION ALL
  SELECT
    retailer_id, banner_id, store_id, valid_from, valid_to,
    'province' AS geography_type,
    'Mendoza' AS geography
  FROM silver.dim_stores
  WHERE province_code = 'AR-M'
),

located_relatives AS (
  SELECT
    relatives.*,
    store_geographies.geography_type,
    store_geographies.geography
  FROM relatives
  INNER JOIN store_geographies
    ON relatives.retailer_id = store_geographies.retailer_id
    AND relatives.banner_id = store_geographies.banner_id
    AND relatives.store_id = store_geographies.store_id
    AND relatives.price_date >= store_geographies.valid_from
    AND (
      store_geographies.valid_to IS NULL
      OR relatives.price_date <= store_geographies.valid_to
    )
),

-- Every category an item counts in: its class, the group and division above, and the total.
-- Division 02 is left out because it includes tobacco, which the basket does not have.
-- GROUP BY instead of UNION: inside the pipeline (not in a SQL warehouse) UNION kept the
-- duplicates, one row per product, and the items with more products weighed more.
item_categories AS (
  SELECT basket_item, category_code
  FROM (
    SELECT basket_item, coicop_code AS category_code FROM silver.basket_products
    UNION ALL
    SELECT basket_item, left(coicop_code, 4) AS category_code FROM silver.basket_products
    UNION ALL
    SELECT basket_item, left(coicop_code, 2) AS category_code FROM silver.basket_products
    WHERE coicop_code LIKE '01%'
    UNION ALL
    SELECT basket_item, 'total' AS category_code FROM silver.basket_products
  )
  GROUP BY basket_item, category_code
),

item_indices AS (
  SELECT
    geography_type,
    geography,
    price_date,
    basket_item,
    avg(log_relative) AS log_index,
    count(DISTINCT ean) AS products,
    count(*) AS series
  FROM located_relatives
  GROUP BY geography_type, geography, price_date, basket_item
),

-- Every item weighs the same, no matter how many stores sell it.
category_indices AS (
  SELECT
    geography_type,
    geography,
    category_code,
    price_date,
    100 * exp(avg(log_index)) AS index_value,
    count(*) AS items,
    sum(products) AS products,
    sum(series) AS series
  FROM item_indices
  INNER JOIN item_categories USING (basket_item)
  GROUP BY geography_type, geography, category_code, price_date
),

-- Stores and retailers repeat across items, so they are counted from the series.
category_coverage AS (
  SELECT
    geography_type,
    geography,
    category_code,
    price_date,
    count(DISTINCT struct(retailer_id, banner_id, store_id)) AS stores,
    count(DISTINCT retailer_id) AS retailers
  FROM located_relatives
  INNER JOIN item_categories USING (basket_item)
  GROUP BY geography_type, geography, category_code, price_date
)

SELECT
  geography_type,
  geography,
  category_code,
  price_date,
  DATE '${index_base_date}' AS base_date,
  CAST(index_value AS DECIMAL(18, 4)) AS index_value,
  items,
  products,
  series,
  stores,
  retailers
FROM category_indices
INNER JOIN category_coverage USING (geography_type, geography, category_code, price_date);
