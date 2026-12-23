{{ config(severity='warn') }}

-- Warn when the monthly unit price of a product in a store moves more than
-- max_monthly_price_ratio times from one month to the next, with one row per month, retailer
-- and product. No real price does that: it is a source error or a package change missing
-- from basket_package_changes. The series still counts in the index until it is reviewed.
with monthly_prices as (
    select *
    from {{ ref('int_basket_monthly_prices') }}
    where price_days >= {{ var('index_min_price_days') }}
)

select
    current_prices.price_month,
    current_prices.retailer_id,
    current_prices.ean,
    count(*) as stores,
    min(current_prices.unit_price / previous_prices.unit_price) as min_ratio,
    max(current_prices.unit_price / previous_prices.unit_price) as max_ratio
from monthly_prices as current_prices
inner join monthly_prices as previous_prices
    on
        current_prices.retailer_id = previous_prices.retailer_id
        and current_prices.banner_id = previous_prices.banner_id
        and current_prices.store_id = previous_prices.store_id
        and current_prices.ean = previous_prices.ean
        and previous_prices.price_month = current_prices.price_month - interval 1 month
where
    current_prices.unit_price / previous_prices.unit_price > {{ var('max_monthly_price_ratio') }}
    or previous_prices.unit_price / current_prices.unit_price > {{ var('max_monthly_price_ratio') }}
group by current_prices.price_month, current_prices.retailer_id, current_prices.ean
