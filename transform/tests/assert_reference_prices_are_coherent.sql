{{ config(severity='warn') }}

-- Warn when a retailer's reference price does not follow from its list price and package
-- (ADR 0002 §6), with one row per day, retailer and problem. list_price_copy matters as
-- much as a wrong number: a retailer that repeats the list price hides shrinkflation.
-- A few odd products are noise, so only problems above a share of its rows are reported.
select
    price_date,
    retailer_id,
    check_result,
    price_rows,
    products,
    round(row_share, 4) as row_share,
    example_ean
from {{ ref('daily_reference_price_checks') }}
where
    price_date >= current_date - {{ var('tested_days') }}
    and check_result != 'coherent'
    and row_share >= {{ var('min_incoherent_share') }}
