-- SCD2 structural invariant: at most one OPEN version per unique_key (t_0c0e5528).
--
-- WHY THIS IS THE TEST THAT MATTERS. A snapshot is a set of rows where
-- `dbt_valid_to IS NULL` means "this is the current version". Two open versions
-- for one key means the current state of that entity is ambiguous: every
-- point-in-time join downstream can match either row, or both, and the answer
-- depends on which the planner picked. It is also the signature of the failure
-- these snapshots are most exposed to — a source that briefly loses rows (the
-- ingest is TRUNCATE + reload, so a run that dies between truncate and the last
-- page leaves a short table) makes dbt invalidate open versions, and a later run
-- re-inserts the key as a NEW open version while the invalidated one is still
-- there. Nothing else in the project would notice: the mart row counts stay
-- plausible and every value is individually valid.
--
-- This is the cheapest possible detector because it needs no history and no
-- reference relation — just the snapshot itself — so it can run on every
-- snapshot regardless of how the source is loaded. It is deliberately NOT
-- severity: warn. A snapshot with two current versions is corrupt, and the
-- mart built on it would publish a silently wrong number.
--
-- Returns one row per offending key (none when healthy).
select
    'snap_employees'        as snapshot,
    employee_id             as unique_key,
    count(*)                as open_versions
from {{ ref('snap_employees') }}
where dbt_valid_to is null
group by 1, 2
having count(*) > 1

union all

select
    'snap_pos_coupons'      as snapshot,
    coupon_id               as unique_key,
    count(*)                as open_versions
from {{ ref('snap_pos_coupons') }}
where dbt_valid_to is null
group by 1, 2
having count(*) > 1

union all

select
    'snap_pos_loyalty_members' as snapshot,
    member_id                as unique_key,
    count(*)                 as open_versions
from {{ ref('snap_pos_loyalty_members') }}
where dbt_valid_to is null
group by 1, 2
having count(*) > 1