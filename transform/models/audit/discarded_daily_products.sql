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

-- How many products without an EAN each retailer published per day (ADR 0002 §3). The rows
-- themselves are not kept: they cannot be compared across chains, and a count per day and
-- retailer is enough to see who publishes them and whether that changes over time.
-- Same batching as int_sepa__prices_classified, so a rewritten day is recounted too.
select
    price_date,
    retailer_id,
    count(*) as discarded_rows,
    count(distinct product_code) as discarded_products,
    count(distinct banner_id || '-' || store_id) as stores,
    any_value(bronze_version) as bronze_version
from {{ ref('stg_sepa__products_without_ean') }}
group by price_date, retailer_id
