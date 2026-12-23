{{
    config(
        materialized='incremental',
        incremental_strategy='microbatch',
        event_time='price_date',
        batch_size='day',
        begin='2026-12-15',
        lookback=7,
        concurrent_batches=false,
        on_schema_change='fail',
    )
}}

-- Daily shelf price index by geography and category, base day = 100: the same formula as
-- fct_price_index on daily prices. It shows how prices move before a month is complete,
-- and it is not comparable with the CPI, which averages a whole month.
-- Trade-off: a series without a price on a day is left out of that day instead of carrying
-- its last price forward. With Coto missing since 2026-12-20 the difference was at most 0.1
-- points, and carried prices would hide that a retailer stopped publishing.
-- After changing index_base_date, run it with --full-refresh.
with current_prices as (
    select *
    from {{ ref('int_basket_daily_prices') }}
    where price_date >= cast('{{ var("index_base_date") }}' as date)
),

-- render() skips the event_time filter: every batch needs the base day, not only its own.
base_prices as (
    select *
    from {{ ref('int_basket_daily_prices').render() }}
    where price_date = cast('{{ var("index_base_date") }}' as date)
),

{{ price_index('price_date', 'interval 1 day', 'base_date', var('index_base_date')) }}
