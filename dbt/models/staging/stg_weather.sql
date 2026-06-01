-- ┌─────────────────────────────────────────────────────────────────────┐
-- │ stg_weather                                                         │
-- │                                                                     │
-- │ Grain: one row per (session_id, time_seconds).                      │
-- │ Weather time-series during the session.                             │
-- │                                                                     │
-- │ Unit-suffixed column names (e.g. air_temp_c, humidity_pct) so the   │
-- │ unit is self-evident at query time.                                 │
-- └─────────────────────────────────────────────────────────────────────┘

with source as (

    select * from {{ source('f1_raw', 'weather') }}

),

renamed as (

    select
        session_id,
        year,
        event_name,
        session_name,
        Time_seconds as time_seconds,

        cast(AirTemp       as float64) as air_temp_c,
        cast(TrackTemp     as float64) as track_temp_c,
        cast(Humidity      as float64) as humidity_pct,
        cast(Pressure      as float64) as pressure_hpa,
        cast(WindSpeed     as float64) as wind_speed_kmh,
        cast(WindDirection as int64)   as wind_direction_deg,
        Rainfall                       as is_raining

    from source

)

select * from renamed
