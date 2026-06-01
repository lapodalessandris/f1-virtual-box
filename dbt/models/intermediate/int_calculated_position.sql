-- int_calculated_position.sql
--
-- Per (session_id, Date, DriverNumber), the live calculated_position.
--
-- This is the heaviest model. It contains:
--   - a recursive position chain (1 + ahead.pos, capped at depth 25),
--   - a tie-breaker via DistanceToDriverAhead,
--   - the boundary overrides (grid at session_min, classified at
--     session_max, classified for each driver's last sample, classified
--     for any sample after the driver's own or the winner's finish),
--   - a forward-fill rescue for sample-async cycles that would
--     otherwise leave a driver with NULL position.
--
-- Materialized incrementally on session_id: a new GP is built once and
-- never recomputed.

{{ config(
    materialized='incremental',
    unique_key=['session_id', 'Date', 'DriverNumber'],
    on_schema_change='sync_all_columns',
    partition_by={'field': 'Date', 'data_type': 'timestamp', 'granularity': 'day'},
    cluster_by=['session_id', 'DriverNumber'],
    incremental_strategy='insert_overwrite'
) }}

with recursive

source_tel as (
    select * from {{ ref('int_telemetry_with_eff_ahead') }}
    {% if is_incremental() %}
      where session_id not in (select distinct session_id from {{ this }})
    {% endif %}
),

auth_leader as (
    select * from {{ ref('int_authoritative_leader') }}
    {% if is_incremental() %}
      where session_id not in (select distinct session_id from {{ this }})
    {% endif %}
),

session_bounds as (
    select * from {{ ref('int_session_bounds') }}
    {% if is_incremental() %}
      where session_id not in (select distinct session_id from {{ this }})
    {% endif %}
),

results as (
    select * from {{ ref('stg_results') }}
    {% if is_incremental() %}
      where session_id not in (select distinct session_id from {{ this }})
    {% endif %}
),

-- ---------------------------------------------------------------------
-- Recursive chain: 1 + ahead.pos via effective_ahead, anchored at the
-- single authoritative leader per (session_id, Date).
-- ---------------------------------------------------------------------
position_chain as (
    -- anchor (position 1)
    select
        t.session_id,
        t.Date,
        t.DriverNumber,
        1 as pos,
        0 as depth
    from source_tel t
    join auth_leader al
        on al.session_id = t.session_id
       and al.Date       = t.Date
       and al.leader     = t.DriverNumber
    where t.is_finished = false

    union all

    -- recursive step
    select
        t.session_id,
        t.Date,
        t.DriverNumber,
        pc.pos + 1   as pos,
        pc.depth + 1 as depth
    from position_chain pc
    join source_tel t
        on t.session_id      = pc.session_id
       and t.Date            = pc.Date
       and t.effective_ahead = pc.DriverNumber
       and t.is_finished     = false
    where pc.depth < 25
),

position_raw as (
    select
        session_id,
        Date,
        DriverNumber,
        min(pos) as pos
    from position_chain
    group by session_id, Date, DriverNumber
),

-- Strict 1..N ordering per Date: ties from sample-async settled by
-- DistanceToDriverAhead ascending, then DriverNumber.
position_resolved as (
    select
        pr.session_id,
        pr.Date,
        pr.DriverNumber,
        row_number() over (
            partition by pr.session_id, pr.Date
            order by pr.pos,
                     t.DistanceToDriverAhead nulls first,
                     pr.DriverNumber
        ) as calculated_position
    from position_raw pr
    left join source_tel t
        on t.session_id   = pr.session_id
       and t.Date         = pr.Date
       and t.DriverNumber = pr.DriverNumber
),
-- Apply boundary + frozen-finish overrides. Flag is_frozen separates
-- deterministic rules (boundaries, last-sample, finished) from
-- recursion output, so the final forward-fill stays surgical.
pre_fill as (
    select
        t.session_id,
        t.Date,
        t.DriverNumber,
        case
            when t.Date = sb.session_min          then true
            when t.Date = sb.session_max          then true
            when t.is_last_sample_for_driver      then true
            when t.is_finished                    then true
            else false
        end as is_frozen,
        case
            -- Corrected: references matching stg_results schema with safe casting
            when t.Date = sb.session_min          then r.grid_position
            when t.Date = sb.session_max          then safe_cast(r.classified_position as int64)
            when t.is_last_sample_for_driver      then safe_cast(r.classified_position as int64)
            when t.is_finished                    then safe_cast(r.classified_position as int64)
            else pr.calculated_position
        end as calculated_position
    from source_tel t
    left join session_bounds sb
        on sb.session_id = t.session_id
    left join results r
        on r.session_id   = t.session_id
       and r.driver_number = t.DriverNumber            -- Corrected column name
    left join position_resolved pr
        on pr.session_id   = t.session_id
       and pr.Date         = t.Date
       and pr.DriverNumber = t.DriverNumber
)
-- Final assembly: forward-fill for recursion-derived NULLs only.
-- Frozen NULLs (retirees pinned to ClassifiedPosition='R' -> NULL)
-- stay NULL — a retired driver should not appear to "keep running".
select
    session_id,
    Date,
    DriverNumber,
    case
        when is_frozen then calculated_position
        else coalesce(
            calculated_position,
            last_value(calculated_position ignore nulls) over (
                partition by session_id, DriverNumber
                order by Date
                rows between unbounded preceding and current row
            )
        )
    end as calculated_position
from pre_fill
