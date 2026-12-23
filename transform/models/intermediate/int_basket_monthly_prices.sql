{{
    config(
        materialized='incremental',
        incremental_strategy='microbatch',
        event_time='price_month',
        batch_size='month',
        begin='2026-12-01',
        lookback=1,
        concurrent_batches=false,
    )
}}

-- Average price per unit of measure of each basket product, by store and month: the input
-- of the monthly price index (ADR 0002 §5). The average of the month, not its last day, is
-- closest to what the INDEC measures.
-- Daily unit prices are averaged, so a package that shrinks within the month counts from
-- that day. lookback=1 also rebuilds the previous month, because a day can arrive late.
select
    cast(date_trunc('month', price_date) as date) as price_month,
    retailer_id,
    banner_id,
    store_id,
    ean,
    avg(unit_price) as unit_price,
    count(*) as price_days
from {{ ref('int_basket_daily_prices') }}
group by
    cast(date_trunc('month', price_date) as date),
    retailer_id,
    banner_id,
    store_id,
    ean
