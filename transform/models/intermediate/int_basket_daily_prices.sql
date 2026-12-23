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

-- Price per unit of measure of each basket product, by store and day: the input of both
-- price indices (ADR 0002 §5). The join with the basket drops ~98 % of each day.
-- lookback matches int_sepa__prices_classified, the only days whose prices can change.
-- After editing basket_products or basket_package_changes, run it with --full-refresh.
with prices as (
    select * from {{ ref('fct_daily_prices') }}
),

basket as (
    select * from {{ ref('basket_products') }}
),

-- Sizes come from the seeds, not from dim_products: the consensus size moves when a chain
-- stops publishing, and that would look like a price change.
package_sizes as (
    select
        ean,
        date '1900-01-01' as valid_from,
        package_quantity
    from basket
    union all
    select
        ean,
        valid_from,
        package_quantity
    from {{ ref('basket_package_changes') }}
),

package_versions as (
    select
        ean,
        valid_from,
        package_quantity,
        lead(valid_from, 1, date '9999-12-31') over (
            partition by ean order by valid_from
        ) as next_valid_from
    from package_sizes
)

select
    prices.price_date,
    prices.retailer_id,
    prices.banner_id,
    prices.store_id,
    prices.ean,
    prices.list_price / package_versions.package_quantity as unit_price
from prices
inner join package_versions
    on
        prices.ean = package_versions.ean
        and prices.price_date >= package_versions.valid_from
        and prices.price_date < package_versions.next_valid_from
