-- One price per product (EAN), store and day: the silver fact (ADR 0002 §1).
-- Rejected rows were already set aside, so a violation here is a bug in the pipeline and
-- stops the update before gold reads it.
CREATE OR REFRESH MATERIALIZED VIEW silver.fct_daily_prices (
  CONSTRAINT complete_key EXPECT (
    price_date IS NOT NULL
    AND retailer_id IS NOT NULL
    AND banner_id IS NOT NULL
    AND store_id IS NOT NULL
    AND ean IS NOT NULL
  ) ON VIOLATION FAIL UPDATE,
  CONSTRAINT positive_prices EXPECT (list_price > 0 AND reference_price > 0)
    ON VIOLATION FAIL UPDATE
)
CLUSTER BY (price_date, ean)
COMMENT 'One valid price per product, store and day.'
AS SELECT * EXCEPT (rejection_reason)
FROM silver.prices_classified
WHERE rejection_reason IS NULL;
