-- int_telemetry_with_eff_ahead.sql
--
-- Per (session_id, Date, driver_number) emits:
--   - is_finished:                TRUE if driver has crossed the line OR
--                                 winner has crossed (whole field in
--                                 cool-down) OR sample_datetime = session_max.
--   - effective_ahead:            DriverAhead with finished predecessors
--                                 walked past via a bounded recursion.
--                                 NULL = no active driver ahead.
--   - is_last_sample_for_driver:  TRUE for each driver's chronologically
--                                 last sample. Used to pin finishers
--                                 whose telemetry ends before finish_date.
--
-- The bridge walk uses WITH RECURSIVE inside this single model: a hop
-- counter up to 25 (max grid size) prevents runaway recursion on dirty
-- data. dbt fully supports embedded recursive CTEs in BigQuery.

with recursive

tel_clean as (
    select
        t.session_id,
        t.sample_datetime,
        t.driver_number,
        t.driver_ahead,
        t.distance_to_driver_ahead_m,
        case
            when t.sample_datetime >= dfd.finish_date         then true
            when t.sample_datetime >= sb.winner_finish_date   then true
            when t.sample_datetime  = sb.session_max          then true
            else false
        end as is_finished
    from {{ ref('int_telemetry') }} t
    left join {{ ref('int_driver_finish_date') }} dfd
        on dfd.session_id = t.session_id
       and dfd.driver_number = t.driver_number
    left join {{ ref('int_session_bounds') }} sb
        on sb.session_id = t.session_id
),

bridge_walk as (
    -- anchor: every telemetry row, hop=0
    select
        session_id,
        sample_datetime,
        driver_number,
        driver_ahead as current_ahead,
        0 as hop
    from tel_clean

    union all

    -- step: advance past finished predecessors only
    select
        bw.session_id,
        bw.sample_datetime,
        bw.driver_number,
        next_t.driver_ahead as current_ahead,
        bw.hop + 1 as hop
    from bridge_walk bw
    join tel_clean next_t
        on next_t.session_id   = bw.session_id
       and next_t.sample_datetime         = bw.sample_datetime
       and next_t.driver_number = bw.current_ahead
       and next_t.is_finished  = true
    where bw.current_ahead is not null
      and bw.hop < 25
),

effective_ahead as (
    select
        session_id,
        sample_datetime,
        driver_number,
        array_agg(current_ahead order by hop desc limit 1)[offset(0)] as effective_ahead
    from bridge_walk
    group by session_id, sample_datetime, driver_number
)

select
    t.session_id,
    t.sample_datetime as Date,                          -- Aliased to match downstream models
    t.driver_number as DriverNumber,                    -- Aliased to match downstream models
    t.distance_to_driver_ahead_m as DistanceToDriverAhead, -- Aliased to match downstream models
    t.is_finished,
    e.effective_ahead,
    row_number() over (
        partition by t.session_id, t.driver_number
        order by t.sample_datetime desc
    ) = 1 as is_last_sample_for_driver
from tel_clean t
left join effective_ahead e
    on e.session_id   = t.session_id
   and e.sample_datetime         = t.sample_datetime
   and e.driver_number = t.driver_number
