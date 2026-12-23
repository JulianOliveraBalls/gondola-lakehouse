{{ config(materialized='table') }}

-- Shelf price index by geography, category and month, base month = 100 (ADR 0002 §5).
-- Jevons: the geometric mean of the price relatives (month / base month) of every series, a
-- product in a store. Only series with enough days in both months count.
with monthly_prices as (
    select *
    from {{ ref('int_basket_monthly_prices') }}
    where price_days >= {{ var('index_min_price_days') }}
),

basket as (
    select * from {{ ref('basket_products') }}
),

relatives as (
    select
        current_prices.price_month,
        current_prices.retailer_id,
        current_prices.banner_id,
        current_prices.store_id,
        current_prices.ean,
        ln(current_prices.unit_price / base_prices.unit_price) as log_relative
    from monthly_prices as current_prices
    inner join monthly_prices as base_prices
        on
            current_prices.retailer_id = base_prices.retailer_id
            and current_prices.banner_id = base_prices.banner_id
            and current_prices.store_id = base_prices.store_id
            and current_prices.ean = base_prices.ean
    where
        base_prices.price_month = cast('{{ var("index_base_month") }}' as date)
        and current_prices.price_month >= base_prices.price_month
),

index_months as (
    select distinct price_month from relatives
),

-- The location each store had that month: its latest SCD2 version that overlaps it.
store_locations as (
    select
        index_months.price_month,
        stores.retailer_id,
        stores.banner_id,
        stores.store_id,
        stores.province_code,
        stores.indec_region
    from index_months
    inner join {{ ref('dim_stores') }} as stores
        on
            stores.valid_from < index_months.price_month + interval 1 month
            and (stores.valid_to is null or stores.valid_to >= index_months.price_month)
    qualify row_number() over (
        partition by
            index_months.price_month, stores.retailer_id, stores.banner_id, stores.store_id
        order by stores.valid_from desc
    ) = 1
),

-- Mendoza is also part of Cuyo. It gets its own index because the DEIE CPI only covers the
-- province, while the INDEC only publishes the region.
store_geographies as (
    select
        * exclude (province_code, indec_region),
        'region' as geography_type,
        indec_region as geography
    from store_locations
    where indec_region is not null
    union all
    select
        * exclude (province_code, indec_region),
        'province' as geography_type,
        'Mendoza' as geography
    from store_locations
    where province_code = 'AR-M'
),

-- Every category an item counts in: its class, the group and division above, and the total.
-- Division 02 is left out because it includes tobacco, which the basket does not have.
item_categories as (
    select basket_item, coicop_code as category_code from basket
    union
    select basket_item, left(coicop_code, 4) as category_code from basket
    union
    select basket_item, left(coicop_code, 2) as category_code from basket
    where coicop_code like '01%'
    union
    select basket_item, 'total' as category_code from basket
),

located_relatives as (
    select
        store_geographies.geography_type,
        store_geographies.geography,
        relatives.*,
        basket.basket_item
    from relatives
    inner join basket
        on relatives.ean = basket.ean
    inner join store_geographies
        on
            relatives.price_month = store_geographies.price_month
            and relatives.retailer_id = store_geographies.retailer_id
            and relatives.banner_id = store_geographies.banner_id
            and relatives.store_id = store_geographies.store_id
),

item_indices as (
    select
        geography_type,
        geography,
        price_month,
        basket_item,
        avg(log_relative) as log_index,
        count(distinct ean) as products,
        count(*) as series
    from located_relatives
    group by geography_type, geography, price_month, basket_item
),

-- Trade-off: every item weighs the same. Pooling the series instead would let the items
-- sold in most stores decide the index. Official expenditure weights would be closer to the
-- CPI, but the basket has no fresh food, so they would not add up to the same thing.
category_indices as (
    select
        item_indices.geography_type,
        item_indices.geography,
        item_categories.category_code,
        item_indices.price_month,
        100 * exp(avg(item_indices.log_index)) as index_value,
        count(*) as items,
        sum(item_indices.products) as products,
        sum(item_indices.series) as series
    from item_indices
    inner join item_categories
        on item_indices.basket_item = item_categories.basket_item
    group by
        item_indices.geography_type,
        item_indices.geography,
        item_categories.category_code,
        item_indices.price_month
),

-- Stores and retailers repeat across items, so they are counted from the series.
category_coverage as (
    select
        located_relatives.geography_type,
        located_relatives.geography,
        item_categories.category_code,
        located_relatives.price_month,
        count(distinct (
            located_relatives.retailer_id,
            located_relatives.banner_id,
            located_relatives.store_id
        )) as stores,
        count(distinct located_relatives.retailer_id) as retailers
    from located_relatives
    inner join item_categories
        on located_relatives.basket_item = item_categories.basket_item
    group by
        located_relatives.geography_type,
        located_relatives.geography,
        item_categories.category_code,
        located_relatives.price_month
)

select
    category_indices.geography_type,
    category_indices.geography,
    category_indices.category_code,
    category_indices.price_month,
    cast('{{ var("index_base_month") }}' as date) as base_month,
    cast(category_indices.index_value as decimal(18, 4)) as index_value,
    cast(category_indices.items as integer) as items,
    cast(category_indices.products as integer) as products,
    cast(category_indices.series as integer) as series,
    cast(category_coverage.stores as integer) as stores,
    cast(category_coverage.retailers as integer) as retailers
from category_indices
inner join category_coverage
    on
        category_indices.geography_type = category_coverage.geography_type
        and category_indices.geography = category_coverage.geography
        and category_indices.category_code = category_coverage.category_code
        and category_indices.price_month = category_coverage.price_month
