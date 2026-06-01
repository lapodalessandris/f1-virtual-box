
with radio as (
    select * from {{ source('f1_raw', 'radio') }}
)

SELECT
    r.session_id as session_id,
    r.time as time_message,
    r.driver as driver_fullname,
    r.text as radio_message
FROM radio r
