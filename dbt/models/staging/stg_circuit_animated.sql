-- ┌─────────────────────────────────────────────────────────────────────┐
-- │ stg_circuit_animated                                                │
-- │                                                                     │
-- │ Grain: one row per (session_id, session_time_seconds, track point). │
-- │                                                                     │
-- │ Time-expanded version of the track layout: for each second of the   │
-- │ session × each spatial point, a flag colour is recorded.            │
-- │                                                                     │
-- │ Volume: ~1.18M rows per race. Materialized as a view for now —      │
-- │ heavy consumers should probably build a mart on top of this rather  │
-- │ than querying directly.                                             │
-- └─────────────────────────────────────────────────────────────────────┘

with source as (

    select * from {{ source('f1_raw', 'circuit_animated') }}

),

renamed as (

    select
        session_id,
        SessionTime_seconds as session_time_seconds,
        Time_seconds        as time_seconds,
        Flag_Color          as flag_color_animated,

        X as x_layout_animated,
        Y as y_layout_animated,
        Z as z_layout_animated,

        Distance as distance_m_layout_animated,
        cast(Sector as int64) as sector_layout_animated,

        Type as type_layout_animated

    from source

)

select * from renamed
