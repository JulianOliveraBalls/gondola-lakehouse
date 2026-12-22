{{ config(event_time='data_date') }}

-- Retailers and their banners (Cencosud: Vea, Jumbo, Disco) as published each day, typed
-- and restricted to the current bronze version. About 30 rows a day.
with current_rows as (
    {{ current_version_rows(source('bronze', 'comercio')) }}
)

select
    date as data_date,
    trim(id_comercio) as retailer_id,
    trim(id_bandera) as banner_id,
    trim(comercio_cuit) as cuit,
    trim(comercio_razon_social) as legal_name,
    trim(comercio_bandera_nombre) as banner_name,
    trim(comercio_bandera_url) as banner_url,
    version as bronze_version
from current_rows
