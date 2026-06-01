-- ┌─────────────────────────────────────────────────────────────────────┐
-- │ stg_laps                                                            │
-- │                                                                     │
-- │ Grain: one row per (session_id, driver, lap_number).                │
-- │ The largest "wide" table in the project; one row per timed lap.     │
-- └─────────────────────────────────────────────────────────────────────┘

with source as (

    select * from {{ source('f1_raw', 'laps') }}

),

renamed as (

    select
        -- Keys & identifiers
        session_id,
        year,
        event_name,
        session_name,
        Driver as abbreviated_driver_name,
        DriverNumber   as driver_number,
        Team           as team,

        -- Lap identifiers
        cast(LapNumber as int64)  as lap_number,
        cast(Stint as int64)      as stint_number,
        cast(Position as int64)   as position,

        -- Timings (already in seconds upstream)
        LapTime_seconds            as lap_time_seconds,
        Sector1Time_seconds        as sector1_time_seconds,
        Sector2Time_seconds        as sector2_time_seconds,
        Sector3Time_seconds        as sector3_time_seconds,
        Sector1SessionTime_seconds as sector1_session_time_seconds,
        Sector2SessionTime_seconds as sector2_session_time_seconds,
        Sector3SessionTime_seconds as sector3_session_time_seconds,
        LapStartTime_seconds       as lap_start_time_seconds,
        Time_seconds               as time_seconds,

        -- Speed trap readings
        SpeedI1 as speed_i1_kmh,
        SpeedI2 as speed_i2_kmh,
        SpeedFL as speed_fl_kmh,
        SpeedST as speed_st_kmh,

        -- Tyres
        Compound          as tyre_compound,
        cast(TyreLife as int64) as tyre_life_laps,
        FreshTyre         as is_fresh_tyre,

        -- Pit
        PitInTime_seconds  as pit_in_time_seconds,
        PitOutTime_seconds as pit_out_time_seconds,

        -- Flags & quality
        IsAccurate      as is_accurate,
        IsPersonalBest  as is_personal_best,
        Deleted         as is_deleted,
        DeletedReason   as deleted_reason,
        FastF1Generated as is_fastf1_generated,

        -- Track status string concatenation (e.g. "125" = clear+yellow+red).
        -- Kept as-is for now; could be split into booleans in a downstream
        -- model if needed.
        TrackStatus as track_status_codes,

        -- Lap start timestamp (parse from raw string)
        safe.parse_timestamp(
            '%Y-%m-%d %H:%M:%E*S', LapStartDate
        ) as lap_start_datetime

    from source

)

select * from renamed
