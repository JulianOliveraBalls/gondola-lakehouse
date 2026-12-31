-- One row per store and SCD2 version of the attributes that decide its region: province,
-- locality and type (ADR 0002 §2). Same rules as dim_stores in dbt.
CREATE OR REFRESH MATERIALIZED VIEW silver.dim_stores (
  CONSTRAINT known_region EXPECT (indec_region IS NOT NULL)
)
COMMENT 'Stores with their INDEC region, one row per version.'
AS WITH stores AS (
  SELECT
    sucursales.date AS data_date,
    trim(sucursales.id_comercio) AS retailer_id,
    trim(sucursales.id_bandera) AS banner_id,
    trim(sucursales.id_sucursal) AS store_id,
    trim(sucursales.sucursales_nombre) AS store_name,
    lower(trim(sucursales.sucursales_tipo)) AS store_type,
    -- Without accents, so a spelling change does not open a new version.
    nullif(
      translate(upper(trim(sucursales.sucursales_localidad)), 'ÁÉÍÓÚÜÑ', 'AEIOUUN'), '-'
    ) AS locality,
    -- Anything that is not an ISO 3166-2:AR code is inferred from the coordinates.
    CASE
      WHEN trim(sucursales.sucursales_provincia) RLIKE '^AR-[A-Z]$'
        THEN trim(sucursales.sucursales_provincia)
    END AS province_code,
    try_cast(sucursales.sucursales_latitud AS DOUBLE) AS latitude,
    try_cast(sucursales.sucursales_longitud AS DOUBLE) AS longitude
  FROM bronze.sucursales
  INNER JOIN current_versions
    ON sucursales.date = current_versions.date
    AND sucursales.version = current_versions.version
),

known_locations AS (
  SELECT DISTINCT province_code, latitude, longitude
  FROM stores
  WHERE province_code IS NOT NULL AND latitude IS NOT NULL
),

unknown_locations AS (
  SELECT DISTINCT latitude, longitude
  FROM stores
  WHERE province_code IS NULL AND latitude IS NOT NULL
),

-- The province of the nearest store that has one. Equirectangular distance, off by well
-- under 1 % at these distances.
inferred_provinces AS (
  SELECT
    unknown_locations.latitude,
    unknown_locations.longitude,
    known_locations.province_code
  FROM unknown_locations
  CROSS JOIN known_locations
  QUALIFY row_number() OVER (
    PARTITION BY unknown_locations.latitude, unknown_locations.longitude
    ORDER BY
      power(unknown_locations.latitude - known_locations.latitude, 2)
      + power(
        (unknown_locations.longitude - known_locations.longitude)
        * cos(radians(unknown_locations.latitude)), 2
      )
  ) = 1
),

resolved AS (
  SELECT
    stores.* EXCEPT (province_code),
    coalesce(stores.province_code, inferred_provinces.province_code) AS province_code
  FROM stores
  LEFT JOIN inferred_provinces
    ON stores.latitude = inferred_provinces.latitude
    AND stores.longitude = inferred_provinces.longitude
),

-- Gaps and islands: a row starts a version when its attributes differ from the day before.
-- Trade-off: AUTO CDC would do it for us, but the province is inferred by comparing stores
-- with each other, and valid_from has to be the date of the data.
flagged AS (
  SELECT
    *,
    CASE
      WHEN lag(struct(province_code, locality, store_type)) OVER (
        PARTITION BY retailer_id, banner_id, store_id ORDER BY data_date
      ) <=> struct(province_code, locality, store_type) THEN 0
      ELSE 1
    END AS starts_version
  FROM resolved
),

numbered AS (
  SELECT
    *,
    sum(starts_version) OVER (
      PARTITION BY retailer_id, banner_id, store_id
      ORDER BY data_date
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS version_number
  FROM flagged
),

versions AS (
  SELECT
    retailer_id,
    banner_id,
    store_id,
    province_code,
    locality,
    store_type,
    min(data_date) AS valid_from,
    max(data_date) AS last_seen_date
  FROM numbered
  GROUP BY retailer_id, banner_id, store_id, version_number, province_code, locality, store_type
),

-- Name and coordinates are type 1: the last published value overwrites the rest.
latest AS (
  SELECT *
  FROM resolved
  QUALIFY row_number() OVER (
    PARTITION BY retailer_id, banner_id, store_id ORDER BY data_date DESC
  ) = 1
)

SELECT
  versions.retailer_id,
  versions.banner_id,
  versions.store_id,
  versions.valid_from,
  date_sub(
    lead(versions.valid_from) OVER (
      PARTITION BY versions.retailer_id, versions.banner_id, versions.store_id
      ORDER BY versions.valid_from
    ), 1
  ) AS valid_to,
  versions.last_seen_date,
  versions.province_code,
  regions.province_name,
  -- INDEC GBA: stores of Buenos Aires province within 40 km of the Obelisco.
  CASE
    WHEN versions.province_code = 'AR-B'
      AND 111.2 * sqrt(
        power(latest.latitude - (-34.6037), 2)
        + power((latest.longitude - (-58.3816)) * cos(radians(latest.latitude)), 2)
      ) <= 40 THEN 'GBA'
    ELSE regions.indec_region
  END AS indec_region,
  versions.locality,
  versions.store_type,
  latest.store_name,
  latest.latitude,
  latest.longitude
FROM versions
INNER JOIN latest
  ON versions.retailer_id = latest.retailer_id
  AND versions.banner_id = latest.banner_id
  AND versions.store_id = latest.store_id
LEFT JOIN silver.province_regions AS regions
  ON versions.province_code = regions.province_code;
