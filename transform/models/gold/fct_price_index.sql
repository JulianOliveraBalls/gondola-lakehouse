{{ config(materialized='table') }}

-- Monthly shelf price index by geography and category, base month = 100 (ADR 0002 §5).
-- Only series with enough days in both months count. The formula is in macros/price_index.
with monthly_prices as (
    select *
    from {{ ref('int_basket_monthly_prices') }}
    where price_days >= {{ var('index_min_price_days') }}
),

base_prices as (
    select *
    from monthly_prices
    where price_month = cast('{{ var("index_base_month") }}' as date)
),

current_prices as (
    select *
    from monthly_prices
    where price_month >= cast('{{ var("index_base_month") }}' as date)
),

{{ price_index('price_month', 'interval 1 month', 'base_month', var('index_base_month')) }}
