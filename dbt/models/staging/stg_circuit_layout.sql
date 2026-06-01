-- ┌─────────────────────────────────────────────────────────────────────┐
-- │ stg_circuit_layout                                                  │
-- │                                                                     │
-- │ Grain: one row per spatial point on the circuit, polymorphic on     │
-- │ the `type` column (single-table inheritance).                       │
-- │                                                                     │
-- │ Possible `type` values and which extra columns they populate:       │
-- │                                                                     │
-- │   type                      | extra populated columns               │
-- │   --------------------------|---------------------------------------|
-- │   track_layout              | distance, sector                       │
-- │   corner_marker             | number, letter, angle, distance       │
-- │   marshal_light             | number, letter, angle, distance       │
-- │   marshal_sector            | number, letter, angle, distance       │
-- │   finish_line_geometric     | distance, sector                       │
-- │   finish_line_visual        | distance, sector                       │
-- │                                                                     │
-- │ Filter by `type` downstream to extract the slice you want.          │
-- └─────────────────────────────────────────────────────────────────────┘

with source as (

    select * from {{ source('f1_raw', 'circuit_layout') }}

),

renamed as (

    select
        session_id,
        type as type_static,

        -- Spatial coordinates (already rotated by the scraper)
        X as x_static,
        Y as y_static,
        Z as z_static,

        -- Position metadata
        Distance as distance_m_static,
        cast(Sector as int64) as sector_static,

        -- Corner / marshal annotations (NULL for track_layout rows)
        Number as marker_number_static,
        Letter as marker_letter_static,
        Angle  as marker_angle_deg_static

    from source

)

select * from renamed
