{{ config(materialized='table') }}

-- The shelf price index next to the official CPI of the same geography and category, both
-- with the same base month = 100 (ADR 0002 §1). Regions compare with the INDEC, Mendoza
-- with the DEIE. A month whose CPI is not published yet keeps its shelf index and a null CPI.
with price_index as (
    select * from {{ ref('fct_price_index') }}
),

official_cpi as (
    select
        'INDEC' as cpi_source,
        'region' as geography_type,
        indec_region as geography,
        coicop_code as category_code,
        cpi_month,
        cast(index_value as double) as index_value
    from {{ ref('indec_cpi') }}
    union all
    -- The DEIE only opens food and drinks as a whole.
    select
        'DEIE' as cpi_source,
        'province' as geography_type,
        'Mendoza' as geography,
        'total' as category_code,
        cpi_month,
        cast(index_value as double) as index_value
    from {{ ref('deie_cpi') }}
    where chapter = 'food_and_drinks'
),

-- Categories the source publishes at all: 01.1.9 has no regional CPI, so it drops out.
comparable_categories as (
    select distinct
        cpi_source,
        geography_type,
        geography,
        category_code
    from official_cpi
),

rebased_cpi as (
    select
        months.geography_type,
        months.geography,
        months.category_code,
        months.cpi_month,
        100 * months.index_value / base.index_value as cpi_index
    from official_cpi as months
    inner join official_cpi as base
        on
            months.geography_type = base.geography_type
            and months.geography = base.geography
            and months.category_code = base.category_code
    where base.cpi_month = cast('{{ var("index_base_month") }}' as date)
),

compared as (
    select
        price_index.geography_type,
        price_index.geography,
        price_index.category_code,
        price_index.price_month,
        price_index.base_month,
        comparable_categories.cpi_source,
        price_index.index_value as shelf_index,
        rebased_cpi.cpi_index
    from price_index
    inner join comparable_categories
        on
            price_index.geography_type = comparable_categories.geography_type
            and price_index.geography = comparable_categories.geography
            and price_index.category_code = comparable_categories.category_code
    left join rebased_cpi
        on
            price_index.geography_type = rebased_cpi.geography_type
            and price_index.geography = rebased_cpi.geography
            and price_index.category_code = rebased_cpi.category_code
            and price_index.price_month = rebased_cpi.cpi_month
)

-- A self join on the previous calendar month instead of lag(): with a month missing, lag()
-- would show a two-month change as a monthly one.
select
    compared.geography_type,
    compared.geography,
    compared.category_code,
    compared.price_month,
    compared.base_month,
    compared.cpi_source,
    compared.shelf_index,
    cast(compared.cpi_index as decimal(18, 4)) as cpi_index,
    cast(
        100 * (compared.shelf_index / previous.shelf_index - 1) as decimal(18, 2)
    ) as shelf_monthly_change_pct,
    cast(
        100 * (compared.cpi_index / previous.cpi_index - 1) as decimal(18, 2)
    ) as cpi_monthly_change_pct,
    cast(compared.shelf_index - compared.cpi_index as decimal(18, 2)) as index_gap_points
from compared
left join compared as previous
    on
        compared.geography_type = previous.geography_type
        and compared.geography = previous.geography
        and compared.category_code = previous.category_code
        and previous.price_month = compared.price_month - interval 1 month
