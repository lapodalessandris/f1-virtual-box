with telemetry as (
    select * from {{ ref('out_telemetry') }}
),  

radio as (
    select * from {{ ref('int_radio') }}
),

race_control as (
    select * from {{ ref('int_race_control') }}
),

results as (
    select * from {{ ref('stg_results') }}
),

weather AS (
    select * from {{ ref('int_weather') }}
),

track as (
    select * from {{ ref('int_track_status') }}
),

session_info as (
    select * from {{ ref('stg_session_info') }}
)

SELECT
    --session_info
    s.*,

    --telemetry
    --t.session_id,
    t.sample_datetime,
    t.driver_number,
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
    t.time_seconds,
    t.session_time_seconds,
    --t.pos_source,
    --t.car_source,
    t.on_racing_line,
    t.live_position as live_position,
    t.position_status,
    t.x as x_driver,
    t.y as y_driver,
    t.z as z_driver,

    --lap
    t.lap_number,
    t.position as lap_position,
    t.tyre_compound,
    t.tyre_life_laps,

    --driver and team info
    res.driver_id,
    res.driver_abbreviation,
    res.broadcast_name,
    --res.first_name,
    res.last_name,
    res.full_name,
    --res.team_id,
    res.team_name,
    final_position,
    classified_position,
    grid_position,
    final_status,
    points,
    laps_completed,
    
    --radio
    r.radio_message,

    --race control
    rc.status,
    rc.flag,
    rc.scope,
    rc.sector_number,
    rc.message,

    --track 
    tr.status_code,
    tr.status_text,
    tr.raw_message,

    --weather
    w.air_temp_c,
    w.track_temp_c,
    w.humidity_pct,
    w.pressure_hpa,
    w.wind_speed_kmh,
    w.wind_direction_deg,
    w.is_raining,

    --layout_dynamic
    --la.type_layout_animated,
    --la.flag_color_animated,
    --la.x_layout_animated,
    --la.y_layout_animated,
    --la.z_layout_animated,
    --la.distance_m_layout_animated,
    --la.sector_layout_animated,

    --layout_static
    --ls.type_static,
    --ls.x_static,
    --ls.y_static,
    --ls.z_static,
    --ls.distance_m_static,
    --ls.sector_static,
    --ls.marker_number_static,
    --ls.marker_letter_static,
    --ls. marker_angle_deg_static

FROM telemetry t  

LEFT JOIN session_info s
    ON t.session_id = s.session_id

LEFT JOIN radio r 
    ON t.session_id = r.session_id
   AND t.driver_number = r.driver_number
   AND t.sample_datetime > r.message_timestamp
   AND t.sample_datetime <= r.next_timestamp_message

LEFT JOIN race_control rc
   ON t.session_id = rc.session_id
   AND t.sample_datetime > CAST(rc.message_datetime AS TIMESTAMP)
   AND t.sample_datetime <= CAST(rc.next_message_datetime AS TIMESTAMP)

LEFT JOIN results res
   ON t.session_id = res.session_id
   AND t.driver_number = res.driver_number

LEFT JOIN weather w
   ON t.session_id = w.session_id
   AND t.session_time_seconds >= w.time_seconds
   AND t.session_time_seconds < w.next_time_seconds

LEFT JOIN track tr
   ON t.session_id = tr.session_id
   AND t.session_time_seconds >= tr.time_seconds
   AND t.session_time_seconds < tr.next_time_seconds   

--LEFT JOIN layout_animated la
    --ON t.session_id = la.session_id
    --AND CAST(t.session_time_seconds AS INT64) = la.session_time_seconds

--LEFT JOIN layout_static ls
    --ON t.session_id = ls.session_id