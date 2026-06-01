with race_control as (
    select * from {{ ref('stg_race_control') }}
)

select 
    *,
    LEAD(message_datetime)
    OVER (
        PARTITION BY
            session_id
        ORDER BY
            message_datetime ASC
    ) as next_message_datetime
from race_control



--CAST(rc.message_datetime AS TIMESTAMP)