with weather as (
    select * from {{ ref('stg_weather') }}
)

SELECT *,
    lead(time_seconds) over (partition by session_id order by time_seconds asc) as next_time_seconds
   
FROM weather