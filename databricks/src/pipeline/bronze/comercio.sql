-- One row per retailer and banner and day.
-- Auto Loader keeps the list of files already read, so a new day in the Volume is the only
-- thing a run loads. date and version come from the folder names (ADR 0001).
CREATE OR REFRESH STREAMING TABLE bronze.comercio (
  -- A column that changes or appears in the source ends up in _rescued_data, not lost.
  CONSTRAINT no_rescued_data EXPECT (_rescued_data IS NULL)
)
CLUSTER BY (date)
COMMENT 'One row per retailer and banner and day.'
AS SELECT *
FROM STREAM read_files(
  '${landing_path}/bronze/comercio',
  format => 'parquet',
  schemaHints => 'date DATE, version STRING'
);
