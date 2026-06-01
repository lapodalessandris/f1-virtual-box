-- ┌─────────────────────────────────────────────────────────────────────┐
-- │ stg_track_status                                                    │
-- │                                                                     │
-- │ Grain: one row per (session_id, time_seconds).                      │
-- │ Each row represents a track status change (flag, safety car, etc).  │
-- │ Both the raw numeric code and the decoded string are kept.          │
-- └─────────────────────────────────────────────────────────────────────┘

with source as (

    select * from {{ source('f1_raw', 'track_status') }}

),

renamed as (

    select
        session_id,
        year,
        event_name,
        session_name,
        Time_seconds  as time_seconds,
        Status        as status_code,
        StatusText    as status_text,
        Message       as raw_message

    from source

)

select * from renamed
