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

-- How many prices each retailer published per day, split into valid ones and each rejection
-- reason. The dashboard reads this summary: the prices themselves are too big to publish.
-- A retailer without rows on a day did not publish any price that day.
select
    price_date,
    retailer_id,
    coalesce(rejection_reason, 'valid') as price_status,
    cast(count(*) as bigint) as price_rows,
    cast(count(distinct ean) as bigint) as products,
    cast(count(distinct (banner_id, store_id)) as bigint) as stores
from {{ ref('int_sepa__prices_classified') }}
group by price_date, retailer_id, coalesce(rejection_reason, 'valid')
