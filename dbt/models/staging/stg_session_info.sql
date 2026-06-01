-- ┌─────────────────────────────────────────────────────────────────────┐
-- │ stg_session_info                                                    │
-- │                                                                     │
-- │ Grain: one row per F1 session, keyed by session_id.                 │
-- │                                                                     │
-- │ Transformations vs raw:                                             │
-- │   - 'round' (SQL keyword) → 'round_number'                          │
-- │   - String dates → typed DATE / TIMESTAMP                           │
-- │   - safe.parse_* used everywhere: NULL on malformed input rather    │
-- │     than failing the whole load.                                    │
-- │   - session_start_time (pandas timedelta) → left NULL for now;      │
-- │     no downstream model uses it.                                    │
-- └─────────────────────────────────────────────────────────────────────┘

with source as (

    select * from {{ source('f1_raw', 'session_info') }}

),

renamed as (

    select
        -- Keys & identifiers
        session_id,
        year,
        `round` as round_number,

        -- Event metadata
        country,
        event_name,
        event_format,
        session_name,

        -- Circuit
        circuit_key,
        circuit_short_name,
        total_laps,

        -- Dates: arrived as strings from the scraper, parse to native types
        safe.parse_date(
            '%Y-%m-%d', left(event_date, 10)
        ) as event_date,

        safe.parse_timestamp(
            '%Y-%m-%d %H:%M:%E*S', session_date
        ) as session_datetime,

        safe.parse_timestamp(
            '%Y-%m-%d %H:%M:%E*S', t0_date
        ) as t0_datetime,

        -- TODO: parse session_start_time (pandas timedelta format)
        -- into seconds. Not used downstream yet, so left NULL.
        cast(null as float64) as session_start_time_seconds

    from source

)

select * from renamed