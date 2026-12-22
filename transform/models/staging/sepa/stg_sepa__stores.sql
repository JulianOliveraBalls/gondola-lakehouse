{{ config(event_time='data_date') }}

-- Stores (retailer + banner + store) as published each day, typed and restricted to the
-- current bronze version. A few thousand rows a day, so the whole history fits in one
-- query: dim_stores builds its SCD2 versions from it (ADR 0002 §2).
with current_rows as (
    {{ current_version_rows(source('bronze', 'sucursales')) }}
)

select
    date as data_date,
    trim(id_comercio) as retailer_id,
    trim(id_bandera) as banner_id,
    trim(id_sucursal) as store_id,
    trim(sucursales_nombre) as store_name,
    -- Retailers spell the same type with different case (Supermercado, supermercado).
    lower(trim(sucursales_tipo)) as store_type,
    trim(sucursales_calle) as street,
    trim(sucursales_numero) as street_number,
    trim(sucursales_codigo_postal) as postal_code,
    -- Upper case without accents, so "Córdoba" and "CORDOBA" are one locality and a
    -- spelling change does not open a new SCD2 version.
    nullif(upper(strip_accents(trim(sucursales_localidad))), '-') as locality,
    -- Only ISO 3166-2:AR codes are trusted; anything else (null, "Buenos Aires") is left
    -- null and inferred from the coordinates in dim_stores.
    case
        when regexp_matches(trim(sucursales_provincia), '^AR-[A-Z]$')
            then trim(sucursales_provincia)
    end as province_code,
    try_cast(sucursales_latitud as double) as latitude,
    try_cast(sucursales_longitud as double) as longitude,
    version as bronze_version
from current_rows
