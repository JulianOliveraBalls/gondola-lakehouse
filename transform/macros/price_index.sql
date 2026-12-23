{#
  Jevons price index by geography, category and period, base period = 100 (ADR 0002 §5):
  the geometric mean of the price relatives (period / base) of every series, a product in a
  store. The monthly and the daily index share it, so they cannot drift apart.

  Continues a WITH clause where the caller defines current_prices (with the period column)
  and base_prices, each with one row per series and period. Only the series in both count.

  Args:
    period_column: Date column with the first day of the period, e.g. 'price_month'.
    period_length: Interval of one period, e.g. 'interval 1 month'.
    base_column: Name of the output column with the base period.
    base_period: Date where the index is 100.
#}
{% macro price_index(period_column, period_length, base_column, base_period) %}
basket as (
    select * from {{ ref('basket_products') }}
),

relatives as (
    select
        current_prices.{{ period_column }},
        current_prices.retailer_id,
        current_prices.banner_id,
        current_prices.store_id,
        current_prices.ean,
        ln(current_prices.unit_price / base_prices.unit_price) as log_relative
    from current_prices
    inner join base_prices
        on
            current_prices.retailer_id = base_prices.retailer_id
            and current_prices.banner_id = base_prices.banner_id
            and current_prices.store_id = base_prices.store_id
            and current_prices.ean = base_prices.ean
),

index_periods as (
    select distinct {{ period_column }} from relatives
),

-- The location each store had in that period: its latest SCD2 version that overlaps it.
store_locations as (
    select
        index_periods.{{ period_column }},
        stores.retailer_id,
        stores.banner_id,
        stores.store_id,
        stores.province_code,
        stores.indec_region
    from index_periods
    inner join {{ ref('dim_stores') }} as stores
        on
            stores.valid_from < index_periods.{{ period_column }} + {{ period_length }}
            and (stores.valid_to is null or stores.valid_to >= index_periods.{{ period_column }})
    qualify row_number() over (
        partition by
            index_periods.{{ period_column }}, stores.retailer_id, stores.banner_id, stores.store_id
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
            relatives.{{ period_column }} = store_geographies.{{ period_column }}
            and relatives.retailer_id = store_geographies.retailer_id
            and relatives.banner_id = store_geographies.banner_id
            and relatives.store_id = store_geographies.store_id
),

item_indices as (
    select
        geography_type,
        geography,
        {{ period_column }},
        basket_item,
        avg(log_relative) as log_index,
        count(distinct ean) as products,
        count(*) as series
    from located_relatives
    group by geography_type, geography, {{ period_column }}, basket_item
),

-- Trade-off: every item weighs the same. Pooling the series instead would let the items
-- sold in most stores decide the index. Official expenditure weights would be closer to the
-- CPI, but the basket has no fresh food, so they would not add up to the same thing.
category_indices as (
    select
        item_indices.geography_type,
        item_indices.geography,
        item_categories.category_code,
        item_indices.{{ period_column }},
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
        item_indices.{{ period_column }}
),

-- Stores and retailers repeat across items, so they are counted from the series.
category_coverage as (
    select
        located_relatives.geography_type,
        located_relatives.geography,
        item_categories.category_code,
        located_relatives.{{ period_column }},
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
        located_relatives.{{ period_column }}
)

select
    category_indices.geography_type,
    category_indices.geography,
    category_indices.category_code,
    category_indices.{{ period_column }},
    cast('{{ base_period }}' as date) as {{ base_column }},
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
        and category_indices.{{ period_column }} = category_coverage.{{ period_column }}
{% endmacro %}
