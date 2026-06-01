with radio as (
    select * from {{ ref('stg_radio') }}
),

session_info as (
    select * from {{ ref('stg_session_info') }}
),

results as (
    select * from {{ ref('stg_results') }}
),

parsed_messages as (
    select
        rad.session_id,
        rad.driver_fullname,
        res.driver_number,
        
        -- Extracts the last word from the full name string
        regexp_extract(
            trim(rad.driver_fullname),
            r'[^ ]+$'
        ) as driver_lastname,

        rad.radio_message,

        -- Constructs absolute timestamp from event date and message time
        parse_timestamp(
            '%Y-%m-%d %H:%M:%S',
            concat(
                cast(s.event_date as string),
                ' ',
                rad.time_message
            )
        ) as message_timestamp

    from radio rad
    left join session_info s
        on rad.session_id = s.session_id
    left join results res
        on rad.session_id = res.session_id
        -- Fixed: references the correct 'last_name' column from stg_results
        and regexp_extract(trim(rad.driver_fullname), r'[^ ]+$') = res.last_name
)

select
    session_id,
    driver_fullname,
    driver_number,
    driver_lastname,
    radio_message,
    message_timestamp,

    -- Fixed: Uses the calculated alias instead of a repetitive parsing block
    lead(message_timestamp) over (
        partition by
            session_id,
            driver_fullname
        order by
            message_timestamp asc
    ) as next_timestamp_message
from parsed_messages