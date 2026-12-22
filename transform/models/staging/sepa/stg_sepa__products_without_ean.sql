{{ config(event_time='price_date') }}

-- Products published without an EAN, restricted to the current version of each day.
-- ADR 0002 §3: they are left out of silver, but how many each retailer publishes is kept
-- in audit. The filter is the exact complement of stg_sepa__prices, so between the two
-- views every current row is accounted for. Like stg_sepa__prices, event_time lets a
-- microbatch model read one date= partition of bronze instead of the whole history.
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
)

select
    date as price_date,
    trim(id_comercio) as retailer_id,
    trim(id_bandera) as banner_id,
    trim(id_sucursal) as store_id,
    -- Without an EAN this is the retailer's internal code, unique only within the retailer.
    trim(id_producto) as product_code,
    version as bronze_version
from current_rows
where coalesce(productos_ean, '') <> '1'
