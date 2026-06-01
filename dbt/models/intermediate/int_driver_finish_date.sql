-- int_driver_finish_date.sql
--
-- Per (session_id, driver_number), the timestamp at which the driver
-- crossed the line for the final time (or stopped emitting telemetry).
--
-- Primary source: End timestamp of the last completed lap.
-- Fallback for retirees who never completed a final lap row:
--   MAX(telemetry.Date) for that driver.

with laps as (
    select * from {{ ref('stg_laps') }}
),

telemetry as (
    select * from {{ ref('int_telemetry') }}
),

results as (
    select * from {{ ref('stg_results') }}
),

last_lap as (
    select
        session_id,
        driver_number,
        -- Corrected: Add the lap duration (converted to milliseconds) to the start timestamp
        max(timestamp_add(lap_start_datetime, interval cast(lap_time_seconds * 1000 as int64) millisecond)) as last_lap_time
    from laps
    group by session_id, driver_number
),

last_telemetry as (
    select
        session_id,
        driver_number,
        max(sample_datetime) as last_time_seconds
    from telemetry
    group by session_id, driver_number
),

drivers as (
    select distinct session_id, driver_number
    from results
)

select
    d.session_id,
    d.driver_number,
    coalesce(l.last_lap_time, t.last_time_seconds) as finish_date
from drivers d
left join last_lap l
    on l.session_id = d.session_id
   and l.driver_number = d.driver_number
left join last_telemetry t
    on t.session_id = d.session_id
   and t.driver_number = d.driver_number