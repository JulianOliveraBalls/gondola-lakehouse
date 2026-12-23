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

-- Deduplicated prices with the reason each row cannot enter silver, if any (ADR 0002 §3, §6).
-- Every comparison partitions by price_date, so a filter on one day (the microbatch of the
-- models below) is pushed down to bronze and only that day is read.
with prices as (
    select * from {{ ref('stg_sepa__prices') }}
),

-- Rows with the same key and the same prices are the same price published twice: collapse
-- them. Trade-off: group by instead of row_number(). A window has to sort the day by seven
-- columns; a hash aggregate does not.
-- Only keys and prices go on: descriptions, brands and packages repeat across 14 M rows a
-- day and belong to the product and store dimensions (star schema), not to the fact.
deduplicated as (
    select
        price_date,
        retailer_id,
        banner_id,
        store_id,
        ean,
        list_price,
        reference_price,
        -- Exact duplicates share the key and both prices, so any of them is as good.
        any_value(promo1_unit_price) as promo1_unit_price,
        any_value(promo2_unit_price) as promo2_unit_price,
        any_value(bronze_version) as bronze_version
    from prices
    group by price_date, retailer_id, banner_id, store_id, ean, list_price, reference_price
),

-- A key still repeated after collapsing exact duplicates has two different prices: there is
-- no way to tell which one is right, so every row of that key is rejected.
counted as (
    select
        *,
        count(*) over (
            partition by price_date, retailer_id, banner_id, store_id, ean
        ) as prices_per_key
    from deduplicated
),

-- A handful of rows, so this join costs nothing next to the day of prices.
placeholders as (
    select * from {{ ref('int_sepa__placeholder_prices') }}
)

select
    counted.* exclude (prices_per_key),
    case
        when prices_per_key > 1 then 'conflicting_prices'
        when counted.list_price is null or counted.list_price <= 0 then 'invalid_list_price'
        when reference_price is null or reference_price <= 0 then 'invalid_reference_price'
        when placeholders.list_price is not null then 'placeholder_price'
    end as rejection_reason
from counted
left join placeholders
    on
        counted.price_date = placeholders.price_date
        and counted.retailer_id = placeholders.retailer_id
        and counted.ean = placeholders.ean
        and counted.list_price = placeholders.list_price
