-- ISO province code to INDEC region: the same seed dbt uses.
CREATE OR REFRESH MATERIALIZED VIEW silver.province_regions
COMMENT 'INDEC region of each province.'
AS SELECT province_code, province_name, indec_region
FROM read_files(
  '${seeds_path}/province_regions.csv',
  format => 'csv',
  header => true,
  schema => 'province_code STRING, province_name STRING, indec_region STRING'
);
