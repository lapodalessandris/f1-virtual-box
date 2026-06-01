-- int_session_bounds.sql
--
-- Per session: MIN/MAX(Date) (boundaries for grid/classified override)
-- and winner_finish_date (= MIN(finish_date) across Finished drivers).
--
-- The winner_finish_date is when the checkered flag fell. Any sample
-- past that point is cool-down data and must NOT contribute to live
-- running order — otherwise drivers on the in-lap get promoted to
-- (wrong) live positions while the actual classification is already
-- determined.

with tel_bounds as (
    select
        session_id,
        min(sample_datetime) as session_min,
        max(sample_datetime) as session_max
    from {{ ref('int_telemetry') }}
    group by session_id
),

winner_finish as (
    select
        dfd.session_id,
        min(dfd.finish_date) as winner_finish_date
    from {{ ref('int_driver_finish_date') }} dfd
    join {{ ref('stg_results') }} r
        on r.session_id = dfd.session_id
       and r.driver_number = dfd.driver_number
    where r.final_status = 'Finished'
    group by dfd.session_id
)

select
    b.session_id,
    b.session_min,
    b.session_max,
    w.winner_finish_date
from tel_bounds b
left join winner_finish w
    on w.session_id = b.session_id
