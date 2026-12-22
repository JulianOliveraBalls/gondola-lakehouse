{{ config(materialized='table') }}

-- One row per store (retailer + banner + store) and SCD2 version of the attributes that
-- decide its region: province, locality and type (ADR 0002 §2). Rebuilt in full from the
-- daily history, a few thousand rows a day.
with stores as (
    select * from {{ ref('stg_sepa__stores') }}
),

regions as (
    select * from {{ ref('province_regions') }}
),

known_locations as (
    select distinct province_code, latitude, longitude
    from stores
    where province_code is not null and latitude is not null
),

unknown_locations as (
    select distinct latitude, longitude
    from stores
    where province_code is null and latitude is not null
),

-- Retailer 10 publishes a few dozen stores without a province, several of them in Mendoza.
-- Take the province of the nearest store that has one: on 2026-12-22 the farthest match
-- was 28 km away, always in the locality the store itself publishes.
inferred_provinces as (
    select
        unknown_locations.latitude,
        unknown_locations.longitude,
        known_locations.province_code
    from unknown_locations
    cross join known_locations
    qualify row_number() over (
        partition by unknown_locations.latitude, unknown_locations.longitude
        order by {{ distance_km(
            'unknown_locations.latitude', 'unknown_locations.longitude',
            'known_locations.latitude', 'known_locations.longitude'
        ) }}
    ) = 1
),

resolved as (
    select
        stores.* exclude (province_code),
        coalesce(stores.province_code, inferred_provinces.province_code) as province_code,
        stores.province_code is null as province_inferred
    from stores
    left join inferred_provinces
        on
            stores.latitude = inferred_provinces.latitude
            and stores.longitude = inferred_provinces.longitude
),

versions as (
    {{ scd2_versions(
        'resolved',
        ['retailer_id', 'banner_id', 'store_id'],
        ['province_code', 'locality', 'store_type'],
        'data_date'
    ) }}
),

-- Name, address and coordinates are type 1: the last published value overwrites the rest.
latest as (
    select *
    from resolved
    qualify row_number() over (
        partition by retailer_id, banner_id, store_id order by data_date desc
    ) = 1
)

select
    versions.retailer_id,
    versions.banner_id,
    versions.store_id,
    versions.valid_from,
    versions.valid_to,
    versions.is_current,
    versions.last_seen_date,
    versions.province_code,
    regions.province_name,
    -- The INDEC GBA region is the city plus 24 districts of Buenos Aires province, which
    -- SEPA does not tell apart from the rest of the province. Approximation: a store of
    -- the province within gba_radius_km of the city centre is GBA, the rest Pampeana.
    case
        when
            versions.province_code = 'AR-B'
            and {{ distance_km(
                'latest.latitude', 'latest.longitude',
                var('gba_centre_latitude'), var('gba_centre_longitude')
            ) }} <= {{ var('gba_radius_km') }}
            then 'GBA'
        else regions.indec_region
    end as indec_region,
    versions.locality,
    versions.store_type,
    latest.store_name,
    latest.street,
    latest.street_number,
    latest.postal_code,
    latest.latitude,
    latest.longitude,
    latest.province_inferred
from versions
inner join latest
    on
        versions.retailer_id = latest.retailer_id
        and versions.banner_id = latest.banner_id
        and versions.store_id = latest.store_id
left join regions
    on versions.province_code = regions.province_code
