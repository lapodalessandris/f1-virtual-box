-- ┌─────────────────────────────────────────────────────────────────────┐
-- │ stg_season_schedule                                                 │
-- │                                                                     │
-- │ Grain: one row per (year, round_number, session_number).            │
-- │                                                                     │
-- │ Raw is wide: 5 (Session*, Session*Date, Session*DateUtc) columns.   │
-- │ We pivot to long here so downstream models don't have to. One row   │
-- │ per planned session of the weekend.                                 │
-- │                                                                     │
-- │ session_number 1..5 maps to the order in which sessions happen:     │
-- │   conventional: FP1, FP2, FP3, Q, R                                 │
-- │   sprint:       FP1, Q,   S,   SQ, R  (varies by year & format)     │
-- └─────────────────────────────────────────────────────────────────────┘

with source as (

    select * from {{ source('f1_raw', 'season_schedule') }}

),

base as (

    select
        year,
        RoundNumber       as round_number,
        Country           as country,
        Location          as location,
        OfficialEventName as official_event_name,
        EventName         as event_name,
        EventFormat       as event_format,

        safe.parse_date('%Y-%m-%d', left(EventDate, 10)) as event_date,

        F1ApiSupport as has_f1_api_support,

        Session1, Session1Date, Session1DateUtc,
        Session2, Session2Date, Session2DateUtc,
        Session3, Session3Date, Session3DateUtc,
        Session4, Session4Date, Session4DateUtc,
        Session5, Session5Date, Session5DateUtc

    from source

),

-- Unpivot the 5 sessions into long form.
-- Each UNION block extracts one of the 5 sessions and tags it with
-- session_number. The five blocks are otherwise identical.
unpivoted as (

    select
        year, round_number, country, location,
        official_event_name, event_name, event_format,
        event_date, has_f1_api_support,
        1                                    as session_number,
        Session1                             as session_name,
        Session1Date                         as session_datetime_local,
        safe.parse_timestamp('%Y-%m-%d %H:%M:%E*S', Session1DateUtc)
                                             as session_datetime_utc
    from base
    where Session1 is not null

    union all

    select
        year, round_number, country, location,
        official_event_name, event_name, event_format,
        event_date, has_f1_api_support,
        2,
        Session2,
        Session2Date,
        safe.parse_timestamp('%Y-%m-%d %H:%M:%E*S', Session2DateUtc)
    from base
    where Session2 is not null

    union all

    select
        year, round_number, country, location,
        official_event_name, event_name, event_format,
        event_date, has_f1_api_support,
        3,
        Session3,
        Session3Date,
        safe.parse_timestamp('%Y-%m-%d %H:%M:%E*S', Session3DateUtc)
    from base
    where Session3 is not null

    union all

    select
        year, round_number, country, location,
        official_event_name, event_name, event_format,
        event_date, has_f1_api_support,
        4,
        Session4,
        Session4Date,
        safe.parse_timestamp('%Y-%m-%d %H:%M:%E*S', Session4DateUtc)
    from base
    where Session4 is not null

    union all

    select
        year, round_number, country, location,
        official_event_name, event_name, event_format,
        event_date, has_f1_api_support,
        5,
        Session5,
        Session5Date,
        safe.parse_timestamp('%Y-%m-%d %H:%M:%E*S', Session5DateUtc)
    from base
    where Session5 is not null

)

select * from unpivoted
