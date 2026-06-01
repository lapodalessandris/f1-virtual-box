-- ┌─────────────────────────────────────────────────────────────────────┐
-- │ stg_race_control                                                    │
-- │                                                                     │
-- │ Grain: one row per race control message.                            │
-- │ Note: messages can be duplicated by design; this is an event log.   │
-- └─────────────────────────────────────────────────────────────────────┘

with source as (

    select * from {{ source('f1_raw', 'race_control') }}

),

renamed as (

    select
        session_id,
        year,
        event_name,
        session_name,

        -- Time already typed as DATETIME upstream; rename for consistency
        Time         as message_datetime,

        Category as category,
        Message  as message,
        Status   as status,
        Flag     as flag,
        Scope    as scope,

        cast(Sector as int64) as sector_number,
        cast(Lap    as int64) as lap_number,

        RacingNumber as driver_number

    from source

)

select * from renamed
