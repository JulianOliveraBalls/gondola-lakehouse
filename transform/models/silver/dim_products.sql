{{ config(materialized='table') }}

-- One row per product (EAN) and SCD2 version of its consensus presentation (ADR 0002 §2):
-- a 500 ml bottle that becomes 450 ml opens a new version, which explains a jump in the
-- reference price. Built from one narrow row per EAN and day, not from the prices.
with presentations as (
    select * from {{ ref('int_sepa__daily_product_presentations') }}
),

-- A size of 1 or less (or no presentation at all) means the retailers publishing that day
-- do not know the size (see int_sepa__daily_product_presentations): keep the last known
-- presentation instead of opening a version. The daily consensus depends on who published
-- each day, and when retailer 12 stopped on 2026-12-20 many EANs were left with only the
-- "1 unit" of retailer 10.
carried as (
    select
        price_date,
        ean,
        coalesce(
            last_value(
                case
                    when package_quantity > 1
                        then struct_pack(package_quantity, package_unit)
                end
                ignore nulls
            ) over (
                partition by ean
                order by price_date
                rows between unbounded preceding and current row
            ),
            struct_pack(package_quantity, package_unit)
        ) as presentation
    from presentations
),

flattened as (
    select
        price_date,
        ean,
        presentation.package_quantity,
        presentation.package_unit
    from carried
),

versions as (
    {{ scd2_versions(
        'flattened',
        ['ean'],
        ['package_quantity', 'package_unit'],
        'price_date'
    ) }}
),

-- Description and brand are type 1: the last published value overwrites the rest.
latest as (
    select *
    from presentations
    qualify row_number() over (partition by ean order by price_date desc) = 1
)

select
    versions.ean,
    versions.valid_from,
    versions.valid_to,
    versions.is_current,
    versions.last_seen_date,
    versions.package_quantity,
    versions.package_unit,
    latest.product_description,
    latest.brand,
    latest.retailers
from versions
inner join latest
    on versions.ean = latest.ean
