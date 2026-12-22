{{ config(materialized='view') }}

-- One price per product (EAN), store and day: the silver fact (ADR 0002 §1).
-- A view over the daily batches of int_sepa__prices_classified, keeping the valid rows.
select * exclude (rejection_reason)
from {{ ref('int_sepa__prices_classified') }}
where rejection_reason is null
