-- Prices of products with an EAN, typed and restricted to the current version of each day.
-- Products without an EAN cannot be compared across chains and are not kept (ADR 0002 §3).
CREATE TEMPORARY VIEW stg_prices AS
SELECT
  productos.date AS price_date,
  -- Ids stay as text: store ids carry leading zeros ("0042") that a cast would drop.
  trim(productos.id_comercio) AS retailer_id,
  trim(productos.id_bandera) AS banner_id,
  trim(productos.id_sucursal) AS store_id,
  trim(productos.id_producto) AS ean,
  -- try_cast: one bad value must not block the day. The row is rejected downstream.
  try_cast(productos.productos_precio_lista AS DECIMAL(18, 2)) AS list_price,
  try_cast(productos.productos_precio_referencia AS DECIMAL(18, 2)) AS reference_price,
  try_cast(productos.productos_precio_unitario_promo1 AS DECIMAL(18, 2)) AS promo1_unit_price,
  try_cast(productos.productos_precio_unitario_promo2 AS DECIMAL(18, 2)) AS promo2_unit_price,
  productos.version AS bronze_version
FROM bronze.productos
INNER JOIN current_versions
  ON productos.date = current_versions.date
  AND productos.version = current_versions.version
WHERE productos.productos_ean = '1';
