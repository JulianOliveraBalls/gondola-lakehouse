-- One row per retailer and banner (ADR 0002 §1), with the attributes of its last day.
CREATE OR REFRESH MATERIALIZED VIEW silver.dim_retailers
COMMENT 'Retailers and their banners.'
AS SELECT
  trim(comercio.id_comercio) AS retailer_id,
  trim(comercio.id_bandera) AS banner_id,
  trim(comercio.comercio_cuit) AS cuit,
  trim(comercio.comercio_razon_social) AS legal_name,
  trim(comercio.comercio_bandera_nombre) AS banner_name,
  trim(comercio.comercio_bandera_url) AS banner_url,
  comercio.date AS last_seen_date
FROM bronze.comercio
INNER JOIN current_versions
  ON comercio.date = current_versions.date
  AND comercio.version = current_versions.version
QUALIFY row_number() OVER (
  PARTITION BY trim(comercio.id_comercio), trim(comercio.id_bandera)
  ORDER BY comercio.date DESC
) = 1;
