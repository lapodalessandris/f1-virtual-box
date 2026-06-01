with track as (
    select * from {{ ref('stg_track_status') }}
)

select 
    *,
    LEAD(time_seconds)
    OVER (
        PARTITION BY
            session_id
        ORDER BY
            time_seconds ASC
    ) as next_time_seconds
from track