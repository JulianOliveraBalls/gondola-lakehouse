{{ config(severity='warn') }}

-- Warn when a retailer seen before has no prices on a recent day, with one row per retailer
-- and missing day. The source does not announce it: retailer 12 (~1 M rows a day) stopped
-- publishing on 2026-12-20 and the day still loaded without errors. A missing chain changes
-- which prices enter the index, so it has to be visible.
with published_days as (
    select data_date
    from {{ ref('stg_metadata__current_versions') }}
    where data_date >= current_date - {{ var('tested_days') }}
),

-- dim_retailers keeps every retailer ever published, also the ones that stopped.
known_retailers as (
    select
        retailer_id,
        any_value(legal_name) as legal_name,
        min(first_seen_date) as first_seen_date,
        max(last_seen_date) as last_seen_date
    from {{ ref('dim_retailers') }}
    group by retailer_id
),

-- Prices and not the retailer file: a retailer listed without prices is missing too.
retailers_with_prices as (
    select distinct
        price_date,
        retailer_id
    from {{ ref('fct_daily_prices') }}
    where price_date >= current_date - {{ var('tested_days') }}
)

select
    published_days.data_date as missing_date,
    known_retailers.retailer_id,
    known_retailers.legal_name,
    known_retailers.last_seen_date
from published_days
inner join known_retailers
    on published_days.data_date > known_retailers.first_seen_date
left join retailers_with_prices
    on
        published_days.data_date = retailers_with_prices.price_date
        and known_retailers.retailer_id = retailers_with_prices.retailer_id
where retailers_with_prices.retailer_id is null
