
with telemetry as (
    select * from {{ ref('int_telemetry') }}
),  

live_pos as (
    select * from {{ ref('int_calculated_position') }}
)

SELECT
    t.session_id,
    t.driver_number,
    t.time_seconds,
    t.session_time_seconds,
    t.sample_datetime,
    t.x,
    t.y,
    t.z,
    t.position_status,
    t.speed_kmh,
    t.rpm,
    t.gear,
    t.throttle_pct,
    t.is_braking,
    t.drs_code,
    t.driver_ahead,
    t.distance_to_driver_ahead_m,
    t.distance_m,
    t.relative_distance_pct,
    t.on_racing_line,
    --t.pos_source,
    --t.car_source,

    --lap
    t.lap_number,
    t.position,
    t.tyre_compound,
    t.tyre_life_laps,

    p.calculated_position as live_position

FROM telemetry t  -- Replace with your actual telemetry CTE/table name
LEFT JOIN live_pos p -- Replace with your actual position CTE/table name
    ON t.session_id = p.session_id
   AND t.sample_datetime = p.Date
   AND t.driver_number = p.DriverNumber