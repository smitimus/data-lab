-- SCD2 structural invariant: validity windows are well-formed (t_0c0e5528).
--
-- A snapshot is only usable as history if every version's window is a proper
-- half-open interval `[dbt_valid_from, dbt_valid_to)`. This asserts that, plus
-- the one property that makes point-in-time joins return a SINGLE row:
-- windows for the same unique_key do not overlap.
--
-- WHY OVERLAP IS THE DEFECT THAT MATTERS. A point-in-time join is written as
--
--     where snap.dbt_valid_from <= <date>
--       and (<date> < snap.dbt_valid_to or snap.dbt_valid_to is null)
--
-- which assumes at most one version matches. If two windows overlap the join
-- SILENTLY fans out — one labor row becomes two priced rows, and a `sum()` over
-- the result doubles the money. No row count changes, no test elsewhere fires,
-- and the mart publishes a number that is wrong by exactly the amount of the
-- overlap. `assert_snapshots_one_current_row_per_key` catches the special case
-- (two open versions) but not the general one, which is what this asserts.
--
-- Windows legitimately ABUT: a closed version's `dbt_valid_to` is the next
-- version's `dbt_valid_from`, which is correct for a half-open interval and is
-- not an overlap. So the check is strict: `next_valid_from < this_valid_to`.
--
-- `dbt_valid_to IS NULL` is the open (current) version and is excluded from the
-- comparison — there is nothing after it.
--
-- Returns one row per overlapping pair (none when healthy).
with ordered as (

    -- snap_employees
    select
        'snap_employees'    as snapshot,
        employee_id         as unique_key,
        dbt_valid_from,
        dbt_valid_to,
        lead(dbt_valid_from) over (partition by employee_id order by dbt_valid_from) as next_valid_from
    from {{ ref('snap_employees') }}
    where dbt_valid_to is not null

    union all

    -- snap_pos_coupons
    select
        'snap_pos_coupons'  as snapshot,
        coupon_id           as unique_key,
        dbt_valid_from,
        dbt_valid_to,
        lead(dbt_valid_from) over (partition by coupon_id order by dbt_valid_from) as next_valid_from
    from {{ ref('snap_pos_coupons') }}
    where dbt_valid_to is not null

    union all

    -- snap_pos_loyalty_members
    select
        'snap_pos_loyalty_members' as snapshot,
        member_id            as unique_key,
        dbt_valid_from,
        dbt_valid_to,
        lead(dbt_valid_from) over (partition by member_id order by dbt_valid_from) as next_valid_from
    from {{ ref('snap_pos_loyalty_members') }}
    where dbt_valid_to is not null

),

inverted as (
    -- dbt_valid_to before dbt_valid_from: the window is inside out, which would
    -- make the version match no date at all and silently vanish from history.
    select
        snapshot,
        unique_key,
        dbt_valid_from,
        dbt_valid_to,
        'inverted_window' as violation,
        'dbt_valid_to is before dbt_valid_from' as detail
    from ordered
    where dbt_valid_to < dbt_valid_from

    union all

    select
        snapshot,
        unique_key,
        dbt_valid_from,
        dbt_valid_to,
        'overlapping_windows' as violation,
        'a later version starts before this one ends' as detail
    from ordered
    where next_valid_from is not null
      and next_valid_from < dbt_valid_to

    union all

    -- Two versions with the SAME dbt_valid_from: the boundary carries no
    -- information, so one of the two is unreachable by any point-in-time join.
    select
        snapshot,
        unique_key,
        dbt_valid_from,
        dbt_valid_to,
        'duplicate_valid_from' as violation,
        'two versions share one dbt_valid_from' as detail
    from ordered
    where next_valid_from = dbt_valid_from
)

select * from inverted
order by snapshot, unique_key, dbt_valid_from