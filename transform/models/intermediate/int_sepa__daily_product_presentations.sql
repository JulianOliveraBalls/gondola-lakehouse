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

-- One row per product (EAN) and day with its description, brand and consensus
-- presentation, the input of dim_products. Retailers often disagree on the presentation
-- of the same EAN (retailer 10 publishes "1 unit" for almost everything), so the
-- dimension keeps the one most retailers publish (decided with the user, 2026-12-22).
-- Each retailer still prices its own presentation; the fact does not depend on this.
-- Reads one day of prices per batch: a product table over the whole history would not fit.
with prices as (
    select * from {{ ref('stg_sepa__prices') }}
),

units as (
    select * from {{ ref('unit_mappings') }}
),

normalized as (
    select
        prices.price_date,
        prices.ean,
        prices.retailer_id,
        cast(prices.package_quantity * units.factor as decimal(18, 4)) as package_quantity,
        units.canonical_unit as package_unit
    from prices
    inner join units
        on {{ unit_key('prices.package_unit') }} = units.unit_key
    -- Zero and negative presentations (retailers 15, 8 and 47) say nothing about the size.
    where prices.package_quantity > 0 and units.canonical_unit is not null
),

-- Each retailer's own presentation: the one most of its stores publish.
retailer_presentations as (
    select
        price_date,
        ean,
        retailer_id,
        package_quantity,
        package_unit,
        count(*) as stores
    from normalized
    group by price_date, ean, retailer_id, package_quantity, package_unit
    qualify row_number() over (
        partition by price_date, ean, retailer_id
        order by stores desc, package_quantity, package_unit
    ) = 1
),

-- The presentation most retailers agree on. A size of 1 or less ("1 unit", "1 g", or
-- 0.18 g for a 180 g pack written in kilos) is what a retailer publishes when it does not
-- know the size, so it only wins when nobody publishes anything else. Without that rule,
-- an EAN sold by retailer 10 and one other flips to "1 unit" on any day the other
-- retailer is missing (retailer 12 stopped publishing on 2026-12-20).
consensus as (
    select
        price_date,
        ean,
        package_quantity,
        package_unit,
        count(*) as presentation_retailers
    from retailer_presentations
    group by price_date, ean, package_quantity, package_unit
    qualify row_number() over (
        partition by price_date, ean
        order by
            package_quantity <= 1 asc,
            presentation_retailers desc,
            sum(stores) desc,
            package_quantity,
            package_unit
    ) = 1
),

descriptions as (
    select
        price_date,
        ean,
        -- Trade-off: mode() picks the most published spelling, but a tie between two
        -- spellings can flip between days. Descriptions are type 1, so a flip only
        -- changes the text shown, never the versions of the dimension.
        mode(trim(product_description)) as product_description,
        mode(trim(brand)) as brand,
        count(distinct retailer_id) as retailers
    from prices
    group by price_date, ean
)

select
    descriptions.price_date,
    descriptions.ean,
    descriptions.product_description,
    descriptions.brand,
    descriptions.retailers,
    consensus.package_quantity,
    consensus.package_unit,
    consensus.presentation_retailers
from descriptions
left join consensus
    on
        descriptions.price_date = consensus.price_date
        and descriptions.ean = consensus.ean
