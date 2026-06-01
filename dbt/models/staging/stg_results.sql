-- ┌─────────────────────────────────────────────────────────────────────┐
-- │ stg_results                                                         │
-- │                                                                     │
-- │ Grain: one row per (session_id, driver_number).                     │
-- │ Final classification, points, finishing status, driver/team meta.   │
-- └─────────────────────────────────────────────────────────────────────┘

with source as (

    select * from {{ source('f1_raw', 'results') }}

),

renamed as (

    select
        -- Keys & identifiers
        session_id,
        year,
        event_name,
        session_name,
        DriverNumber  as driver_number,
        DriverId      as driver_id,

        -- Driver names (multiple variants for different display needs)
        Abbreviation   as driver_abbreviation,
        BroadcastName  as broadcast_name,
        FirstName      as first_name,
        LastName       as last_name,
        FullName       as full_name,

        -- Team
        TeamId    as team_id,
        TeamName  as team_name,
        TeamColor as team_color_hex,

        -- Identity / media
        CountryCode as country_code,
        HeadshotUrl as headshot_url,

        -- Outcome
        cast(Position as int64)     as final_position,
        ClassifiedPosition          as classified_position,
        cast(GridPosition as int64) as grid_position,
        Status                      as final_status,
        cast(Points as float64)     as points,
        cast(Laps as int64)         as laps_completed,

        -- Times (Q1/Q2/Q3 NULL for Race sessions, kept for consistency)
        Q1_seconds   as q1_seconds,
        Q2_seconds   as q2_seconds,
        Q3_seconds   as q3_seconds,
        Time_seconds as race_time_seconds

    from source

)

select * from renamed
