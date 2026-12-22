{{ config(event_time='price_date') }}

-- Prices of products with an EAN, typed and restricted to the current version of each day.
-- A row-by-row view on purpose: deduplication and validation compare rows with each other,
-- so they run day by day in int_sepa__prices_classified instead of over the whole history.
-- event_time lets the microbatch model filter this view to one day, which DuckDB pushes
-- down to the date= partition of bronze.
with current_versions as (
    select * from {{ ref('stg_metadata__current_versions') }}
),

products as (
    select * from {{ source('bronze', 'productos') }}
),

current_rows as (
    select products.*
    from products
    inner join current_versions
        on
            products.date = current_versions.data_date
            and products.version = current_versions.version
),

-- ADR 0002 §3: products without an EAN only have a code that is unique within a retailer,
-- so they cannot be compared across chains and are not kept. Filtering on the flag also
-- resolves the known duplicates (retailer 5 publishes some EANs twice, flagged 0 and 1),
-- which is the "keep the row with productos_ean = 1" rule of the ADR.
with_ean as (
    select * from current_rows
    where productos_ean = '1'
),

typed as (
    select
        date as price_date,
        -- Ids stay as text: store ids carry leading zeros ("0042") that a cast would drop.
        trim(id_comercio) as retailer_id,
        trim(id_bandera) as banner_id,
        trim(id_sucursal) as store_id,
        trim(id_producto) as ean,
        productos_descripcion as product_description,
        productos_marca as brand,
        try_cast(productos_cantidad_presentacion as decimal(18, 4)) as package_quantity,
        productos_unidad_medida_presentacion as package_unit,
        try_cast(productos_precio_lista as decimal(18, 2)) as list_price,
        try_cast(productos_precio_referencia as decimal(18, 2)) as reference_price,
        try_cast(productos_cantidad_referencia as decimal(18, 4)) as reference_quantity,
        productos_unidad_medida_referencia as reference_unit,
        try_cast(productos_precio_unitario_promo1 as decimal(18, 2)) as promo1_unit_price,
        productos_leyenda_promo1 as promo1_label,
        try_cast(productos_precio_unitario_promo2 as decimal(18, 2)) as promo2_unit_price,
        productos_leyenda_promo2 as promo2_label,
        version as bronze_version
    -- Trade-off: try_cast turns an unparseable price into null instead of failing the run.
    -- One bad value from one retailer must not block the whole day; the row is classified
    -- as rejected downstream.
    from with_ean
)

select * from typed
