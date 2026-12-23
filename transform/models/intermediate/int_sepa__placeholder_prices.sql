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

-- Placeholder prices: one price repeated across many unrelated products that the retailer
-- sells at other prices. On 2026-12-18 retailer 11 published 14309.00 for 744 products, from
-- vinegar to powdered juice. One row per day, retailer, product and price to reject; most
-- days have none.
-- A model of its own because it compares every price with a median: inside
-- int_sepa__prices_classified a whole day (~14 M wide rows) no longer fits in memory.
with prices as (
    select
        price_date,
        retailer_id,
        ean,
        list_price
    from {{ ref('stg_sepa__prices') }}
    where list_price > 0
),

-- Collapse the stores: a few hundred thousand rows instead of 14 M.
product_prices as (
    select
        price_date,
        retailer_id,
        ean,
        list_price,
        count(*) as stores
    from prices
    group by price_date, retailer_id, ean, list_price
),

-- What each retailer charges for each product that day. Compared within the retailer, not
-- across chains: some chains sell by the pack an EAN that others sell by the unit, and
-- in-store codes (prefix 2) are different products in each chain.
retailer_medians as (
    select
        price_date,
        retailer_id,
        ean,
        median(list_price) as median_list_price
    from prices
    group by price_date, retailer_id, ean
),

compared as (
    select
        product_prices.*,
        product_prices.list_price / retailer_medians.median_list_price as price_ratio
    from product_prices
    inner join retailer_medians
        on
            product_prices.price_date = retailer_medians.price_date
            and product_prices.retailer_id = retailer_medians.retailer_id
            and product_prices.ean = retailer_medians.ean
),

-- Trade-off: a plain "N times the median" rule is simpler but rejects good prices. Retailer
-- 11 publishes some drinks at a tenth of their price in most stores, so its median is the
-- wrong one and the real price would be the outlier.
placeholders as (
    select
        price_date,
        retailer_id,
        list_price
    from compared
    group by price_date, retailer_id, list_price
    having
        count(*) >= {{ var('placeholder_min_products') }}
        and count(*) filter (where price_ratio > 1.5 or price_ratio < 1 / 1.5) >= 0.5 * count(*)
)

select
    compared.price_date,
    compared.retailer_id,
    compared.ean,
    compared.list_price,
    compared.stores
from compared
inner join placeholders
    on
        compared.price_date = placeholders.price_date
        and compared.retailer_id = placeholders.retailer_id
        and compared.list_price = placeholders.list_price
-- Products that really cost that much keep their price.
where abs(compared.price_ratio - 1) > 0.05
