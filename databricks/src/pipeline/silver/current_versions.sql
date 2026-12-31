-- The bronze version silver must read for each day.
-- Trade-off: dbt takes it from ingestion_runs, the latest successful run (ADR 0001 §3). That
-- SQLite file is not copied here, so this is the newest version in bronze. Both match while a
-- day has a single version.
CREATE TEMPORARY VIEW current_versions AS
SELECT
  date,
  max(version) AS version
FROM bronze.comercio
GROUP BY date;
