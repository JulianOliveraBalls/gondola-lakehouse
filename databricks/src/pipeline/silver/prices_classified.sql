-- Deduplicated prices with the reason each row cannot enter the fact, if any (ADR 0002 §3, §6).
-- The expectations only warn: they put the count of each reason in the event log of the
-- pipeline, and the rejected rows stay here to be audited.
CREATE OR REFRESH MATERIALIZED VIEW silver.prices_classified (
  CONSTRAINT no_conflicting_prices
    EXPECT (rejection_reason IS DISTINCT FROM 'conflicting_prices'),
  CONSTRAINT valid_list_price
    EXPECT (rejection_reason IS DISTINCT FROM 'invalid_list_price'),
  CONSTRAINT valid_reference_price
    EXPECT (rejection_reason IS DISTINCT FROM 'invalid_reference_price'),
  CONSTRAINT no_placeholder_price
    EXPECT (rejection_reason IS DISTINCT FROM 'placeholder_price')
)
CLUSTER BY (price_date)
COMMENT 'Every deduplicated price, with the reason it was rejected.'
-- Rows with the same key and the same prices are one price published twice: collapse them.
AS WITH deduplicated AS (
  SELECT
    price_date,
    retailer_id,
    banner_id,
    store_id,
    ean,
    list_price,
    reference_price,
    -- max instead of any_value: a deterministic result can be refreshed incrementally.
    max(promo1_unit_price) AS promo1_unit_price,
    max(promo2_unit_price) AS promo2_unit_price,
    max(bronze_version) AS bronze_version
  FROM stg_prices
  GROUP BY price_date, retailer_id, banner_id, store_id, ean, list_price, reference_price
),

-- A key still repeated has two different prices: there is no way to tell which one is right.
counted AS (
  SELECT
    *,
    count(*) OVER (
      PARTITION BY price_date, retailer_id, banner_id, store_id, ean
    ) AS prices_per_key
  FROM deduplicated
)

SELECT
  counted.* EXCEPT (prices_per_key),
  CASE
    WHEN counted.prices_per_key > 1 THEN 'conflicting_prices'
    WHEN counted.list_price IS NULL OR counted.list_price <= 0 THEN 'invalid_list_price'
    WHEN counted.reference_price IS NULL OR counted.reference_price <= 0
      THEN 'invalid_reference_price'
    WHEN placeholders.list_price IS NOT NULL THEN 'placeholder_price'
  END AS rejection_reason
FROM counted
LEFT JOIN silver.placeholder_prices AS placeholders
  ON counted.price_date = placeholders.price_date
  AND counted.retailer_id = placeholders.retailer_id
  AND counted.ean = placeholders.ean
  AND counted.list_price = placeholders.list_price;
