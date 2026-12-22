-- One row per data date with the bronze version that silver must read.
-- ADR 0001 §3: the current version is the one written by the latest successful run of the
-- day, not the newest folder on disk. A folder can exist without a success row (a crash
-- between publish and finish), and an older run can be the latest success after a skip.
with runs as (
    select * from {{ source('metadata', 'ingestion_runs') }}
),

successful_runs as (
    select
        cast(data_date as date) as data_date,
        version,
        finished_at
    from runs
    where status = 'success'
)

select
    data_date,
    version
from successful_runs
qualify row_number() over (partition by data_date order by finished_at desc) = 1
