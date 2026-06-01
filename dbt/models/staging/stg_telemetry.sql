-- ┌─────────────────────────────────────────────────────────────────────┐
-- │ stg_telemetry                                                       │
-- │                                                                     │
-- │ Grain: one row per (session_id, driver, sample).                    │
-- │ Volume: 15k-400k rows per race depending on the sample rate.        │
-- │                                                                     │
-- │ Unit suffixes on columns where unit isn't obvious from the name:    │
-- │   - Speed → speed_kmh                                               │
-- │   - Throttle → throttle_pct                                         │
-- │   - Distance, DistanceToDriverAhead → *_m                           │
-- │                                                                     │
-- │ pos_source / car_source: provenance flags from FastF1 indicating    │
-- │ whether a value is original ('pos'/'car') or interpolated.          │
-- └─────────────────────────────────────────────────────────────────────┘

with source as (

    select * from {{ source('f1_raw', 'telemetry') }}

),

renamed as (

    select
        -- Keys
        session_id,
        Driver as driver_number,

        -- Time references
        Time_seconds        as time_seconds,
        SessionTime_seconds as session_time_seconds,

        -- Date arrives as string from the scraper; parse to timestamp
        safe.parse_timestamp(
            '%Y-%m-%d %H:%M:%E*S', Date
        ) as sample_datetime,

        -- Position (already rotated upstream)
        X as x,
        Y as y,
        Z as z,
        Status as position_status,

        -- Car telemetry channels
        cast(Speed    as float64) as speed_kmh,
        cast(RPM      as float64) as rpm,
        cast(nGear    as int64)   as gear,
        cast(Throttle as float64) as throttle_pct,
        Brake                     as is_braking,
        cast(DRS      as int64)   as drs_code,

        -- Driver-ahead enrichment (may be NULL on chaotic laps)
        DriverAhead              as driver_ahead,
        DistanceToDriverAhead    as distance_to_driver_ahead_m,

        -- Distance / progression
        Distance         as distance_m,
        RelativeDistance as relative_distance_pct,

        -- Provenance flags (pos vs car, original vs interpolated)
        Source     as pos_source,
        Source_car as car_source,

        -- Quality flag from the scraper
        OnRacingLine as on_racing_line

    from source

)

select * from renamed
