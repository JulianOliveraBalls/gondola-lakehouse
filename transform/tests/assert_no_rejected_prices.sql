{{ config(severity='warn') }}

-- Warn when a recent day has rejected prices, with one row per day, retailer and reason so
-- the stored failure says who published what (ADR 0002 §6). The rows are already kept out
-- of silver; this only makes the cut visible.
select
    price_date,
    retailer_id,
    rejection_reason,
    count(*) as rejected_rows
from {{ ref('rejected_daily_prices') }}
where price_date >= current_date - {{ var('tested_days') }}
group by price_date, retailer_id, rejection_reason
