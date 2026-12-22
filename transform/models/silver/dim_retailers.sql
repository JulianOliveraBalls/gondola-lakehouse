{{ config(materialized='table') }}

-- One row per retailer and banner (ADR 0002 §1), with the attributes of the last day it
-- was published. No SCD2: names and URLs do not reach gold (ADR 0002 §2).
with retailers as (
    select * from {{ ref('stg_sepa__retailers') }}
)

select
    retailer_id,
    banner_id,
    cuit,
    legal_name,
    banner_name,
    banner_url,
    min(data_date) over (partition by retailer_id, banner_id) as first_seen_date,
    data_date as last_seen_date
from retailers
qualify row_number() over (partition by retailer_id, banner_id order by data_date desc) = 1
