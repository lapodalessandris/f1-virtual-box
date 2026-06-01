with laps as (
    select * from {{ ref('stg_laps') }}
),

telemetry as (
    select * from {{ ref('stg_telemetry') }}
),

results as (
    select * from {{ ref('stg_results') }}
)

SELECT
    t.*,
    l.lap_number,
    l.position,
    l.tyre_compound,
    l.tyre_life_laps

FROM telemetry t
JOIN 
    laps l
    ON  t.driver_number           = l.driver_number      -- same driver
    AND t.session_id        = l.session_id            -- same session
    AND t.session_time_seconds >= l.lap_start_time_seconds  -- after lap start
    AND t.session_time_seconds  < l.time_seconds          -- before lap end