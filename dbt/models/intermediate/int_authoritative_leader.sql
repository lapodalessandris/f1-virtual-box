-- int_authoritative_leader.sql
--
-- Per (session_id, Date), the driver who is the "true" race leader.
--
-- Why this exists: FastF1 sets DriverAhead=NULL whenever there is no
-- car physically ahead on the racing line. For lapped drivers in
-- empty track sections this fires even though they're not the race
-- leader, producing multiple "candidate" leaders at one Date and
-- (if not handled) breaking the recursion with parallel chains.
--
-- Algorithm (window-based, no temporal recursion): for each
-- (session_id, candidate) keep a running count of how many times
-- that driver has been a candidate (effective_ahead IS NULL) up to
-- and including the current Date. The true race leader accumulates
-- hundreds of tallies and dominates over transient lapped candidates.

with candidate_anchors as (
    select session_id, Date, DriverNumber as candidate
    from {{ ref('int_telemetry_with_eff_ahead') }}
    where effective_ahead is null
      and is_finished = false
),

candidate_running_count as (
    select
        session_id,
        Date,
        candidate,
        count(*) over (
            partition by session_id, candidate
            order by Date
            rows between unbounded preceding and current row
        ) as run_cnt
    from candidate_anchors
),

ranked as (
    select
        session_id,
        Date,
        candidate,
        row_number() over (
            partition by session_id, Date
            order by run_cnt desc, candidate
        ) as rn
    from candidate_running_count
)

select
    session_id,
    Date,
    candidate as leader
from ranked
where rn = 1
