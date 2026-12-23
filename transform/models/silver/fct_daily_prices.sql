{{ config(materialized='view', event_time='price_date') }}

-- One price per product (EAN), store and day: the silver fact (ADR 0002 §1).
-- A view over the daily batches of int_sepa__prices_classified, keeping the valid rows.
-- event_time lets the monthly microbatch of the index read one month instead of everything.
select * exclude (rejection_reason)
from {{ ref('int_sepa__prices_classified') }}
where rejection_reason is null
