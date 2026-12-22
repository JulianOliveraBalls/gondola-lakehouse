{{ config(materialized='view') }}

-- Rows kept out of fct_daily_prices, with the reason (ADR 0002 §6). They are set apart
-- instead of failing the run: one retailer's error must not leave the whole day out.
select *
from {{ ref('int_sepa__prices_classified') }}
where rejection_reason is not null
