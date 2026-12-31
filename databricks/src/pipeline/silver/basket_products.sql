-- Products of the index basket with their fixed package size: the same seed dbt uses.
-- basket_package_changes is still empty, so it is not read here.
CREATE OR REFRESH MATERIALIZED VIEW silver.basket_products (
  CONSTRAINT known_size EXPECT (package_quantity > 0) ON VIOLATION FAIL UPDATE
)
COMMENT 'Products of the index basket.'
AS SELECT ean, basket_item, coicop_code, package_quantity, package_unit, product_name
FROM read_files(
  '${seeds_path}/basket_products.csv',
  format => 'csv',
  header => true,
  schema => 'ean STRING, basket_item STRING, coicop_code STRING, package_quantity DOUBLE, package_unit STRING, product_name STRING'
);
