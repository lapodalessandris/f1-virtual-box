-- ┌─────────────────────────────────────────────────────────────────────┐
-- │ stg_session_status                                                  │
-- │                                                                     │
-- │ Grain: one row per (session_id, time_seconds).                      │
-- │ Session lifecycle: Started → Finished → Finalised, plus aborts.     │
-- └─────────────────────────────────────────────────────────────────────┘

with source as (

    select * from {{ source('f1_raw', 'session_status') }}

),

renamed as (

    select
        session_id,
        year,
        event_name,
        session_name,
        Time_seconds  as time_seconds,
        Status        as status

    from source

)

select * from renamed
