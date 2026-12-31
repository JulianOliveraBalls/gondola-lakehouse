-- One row per product, store and day, as published by each retailer.
-- Auto Loader keeps the list of files already read, so a new day in the Volume is the only
-- thing a run loads. date and version come from the folder names (ADR 0001).
CREATE OR REFRESH STREAMING TABLE bronze.productos (
  -- A column that changes or appears in the source ends up in _rescued_data, not lost.
  CONSTRAINT no_rescued_data EXPECT (_rescued_data IS NULL)
)
CLUSTER BY (date)
COMMENT 'One row per product, store and day, as published by each retailer.'
AS SELECT *
FROM STREAM read_files(
  '${landing_path}/bronze/productos',
  format => 'parquet',
  schemaHints => 'date DATE, version STRING'
);
