{{
    config(
        materialized='incremental',
        incremental_strategy='microbatch',
        event_time='price_date',
        batch_size='day',
        begin='2026-12-15',
        lookback=7,
        concurrent_batches=false,
    )
}}

-- How each retailer computes reference_price, per day (ADR 0002 §6). Retailers follow
-- different conventions, so the check accepts any of them and flags what none explains:
--   * list_price / package size, per reference unit or per reference_quantity of it
--     (most retailers);
--   * list_price / reference_quantity, per 1, 100 or 1000 g or ml. Retailers 10 and 47
--     publish "1 unit" as the package and its real content as the reference quantity.
-- Only the rate per day and retailer is kept, like discarded_daily_products.
with prices as (
    select *
    from {{ ref('stg_sepa__prices') }}
    -- The rest is already rejected in int_sepa__prices_classified.
    where list_price > 0 and reference_price > 0
),

units as (
    select * from {{ ref('unit_mappings') }}
),

presentations as (
    select * from {{ ref('int_sepa__daily_product_presentations') }}
),

-- Doubles, not decimals: a price times a size overflows decimal(18, 4), and the check has
-- a tolerance anyway.
sized as (
    select
        prices.price_date,
        prices.retailer_id,
        prices.ean,
        cast(prices.list_price as double) as list_price,
        cast(prices.reference_price as double) as reference_price,
        package_units.canonical_unit as package_unit,
        reference_units.canonical_unit as reference_unit,
        cast(prices.package_quantity as double)
        * cast(package_units.factor as double) as package_size,
        cast(prices.reference_quantity as double)
        * cast(reference_units.factor as double) as reference_size,
        cast(reference_units.factor as double) as reference_unit_size,
        -- The consensus size tells a copied list price apart from a product that is really
        -- sold by the unit, or whose package is the reference unit (a 1 l bottle).
        coalesce(
            presentations.package_unit in ('g', 'ml')
            and presentations.package_quantity not in (1, 10, 100, 1000),
            false
        ) as needs_unit_price
    from prices
    left join units as package_units
        on {{ unit_key('prices.package_unit') }} = package_units.unit_key
    left join units as reference_units
        on {{ unit_key('prices.reference_unit') }} = reference_units.unit_key
    left join presentations
        on
            prices.price_date = presentations.price_date
            and prices.ean = presentations.ean
),

checked as (
    select
        *,
        abs(reference_price / list_price - 1) <= 0.001 as equals_list_price,
        package_unit = reference_unit
        and (
            {{ is_close('reference_price * package_size / reference_unit_size', 'list_price') }}
            or {{ is_close('reference_price * package_size / nullif(reference_size, 0)', 'list_price') }}
        ) as matches_package,
        {{ is_close('reference_price * reference_size', 'list_price') }}
        or {{ is_close('reference_price * reference_size / 100', 'list_price') }}
        or {{ is_close('reference_price * reference_size / 1000', 'list_price') }}
            as matches_content
    from sized
),

classified as (
    select
        *,
        case
            -- First, because "1 unit" at the list price also matches its own package.
            when equals_list_price and needs_unit_price then 'list_price_copy'
            when matches_package or matches_content then 'coherent'
            when equals_list_price then 'list_price_copy'
            when package_unit is null or reference_unit is null then 'unknown_unit'
            else 'incoherent'
        end as check_result
    from checked
)

select
    price_date,
    retailer_id,
    check_result,
    count(*) as price_rows,
    count(distinct ean) as products,
    count(*) / sum(count(*)) over (partition by price_date, retailer_id) as row_share,
    min(ean) as example_ean
from classified
group by price_date, retailer_id, check_result
