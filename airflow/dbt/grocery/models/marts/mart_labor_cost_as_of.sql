-- Labor cost restated at the employee's rate AS OF each scheduled day (t_0c0e5528).
--
-- WHAT THIS IS FOR. `mart_employee_cost` prices every historical day with the
-- employee's CURRENT attributes: it joins `stg_employees` on employee_id alone
-- and computes `actual_hours * e.hourly_rate` for scheduled_date rows that may
-- be weeks old (measured on the test slot: 2,082 employee-day rows spanning
-- 2026-08-24 → 2026-10-11, joined to 145 employees whose attributes change over
-- time). When a rate moves — a raise, a transfer, a correction — every past day
-- silently restates, and nothing in the stack records that it did. This mart
-- exists to make that visible: it prices each day with the rate that actually
-- applied on THAT day, joined out of `snap_employees`, and reports the gap
-- against the current-attribute number.
--
-- GRAIN: one row per (employee_id, scheduled_date) — deliberately identical to
-- `mart_employee_cost`'s grain, so the two are directly comparable and the
-- `restatement_delta` column is meaningful rather than a cross-grain artifact.
-- That identity is the reason this is a mart and not a metric over a join.
--
-- WHY A LEFT JOIN AND NOT AN INNER ONE. The snapshot only contains employees as
-- of the FIRST snapshot run after it was introduced (t_0c0e5528): the sources
-- are TRUNCATE + reloaded, so no pre-existing history can be recovered. Labor
-- history that predates that first run therefore has no matching version window
-- and would vanish under an inner join — 2,082 rows today, all of them. So the
-- snapshot is LEFT JOINed and the snapshot-derived columns are NULL when no
-- version covers the date, with `has_asof_rate` marking it. `asof_*` is the
-- trustworthy column and `current_*` is the comparison; a NULL `asof_hourly_rate`
-- means "the as-of basis is unavailable for this day, use the current-attribute
-- number and do not read the delta". `rate_source` names which basis produced
-- the row so a dashboard can filter rather than silently average the two.
--
-- THE POINT-IN-TIME JOIN, and why it is written the long way:
--     snap.dbt_valid_from <= s.scheduled_date
--       and (s.scheduled_date < snap.dbt_valid_to or snap.dbt_valid_to is null)
-- i.e. a half-open interval `[dbt_valid_from, dbt_valid_to)`. This is the window
-- dbt guarantees, and `assert_snapshot_windows_do_not_overlap` exists to keep it
-- single-valued; were two versions to overlap this join would fan out and double
-- the money with no row-count change, which is why that test is `error` and not
-- `warn`.
--
-- `scheduled_date` is a DATE and `dbt_valid_from`/`dbt_valid_to` are TIMESTAMPTZ.
-- Comparing the two directly promotes the date to midnight UTC, which is what
-- makes the boundary behave: a version that starts at 00:39 on day D covers D
-- (midnight < 00:39), and the day D-1 version ends at exactly 00:39 on D, so D-1
-- does not. This is why the raw comparison is safe and needs no cast; a cast
-- that truncated `dbt_valid_from` to a date would instead make the boundary day
-- belong to BOTH versions.
--
-- Source: snap_employees (SCD2, t_0c0e5528) + mart_employee_cost.

{{
    config(
        materialized='table'
    )
}}

with labor as (
    -- The current-attribute baseline: same grain, priced from stg_employees.
    select
        employee_id,
        scheduled_date,
        location_id,
        department,
        full_name,
        job_title,
        status,
        hourly_rate               as current_hourly_rate,
        scheduled_hours,
        actual_hours_worked,
        scheduled_labor_cost,
        actual_labor_cost,
        cost_variance,
        daily_revenue,
        labor_pct_of_revenue
    from {{ ref('mart_employee_cost') }}
),

-- The employee attribute values that applied on each scheduled day, per the SCD2
-- history. This is a pure LEFT JOIN and no fan-out guard is applied here: the
-- window predicate is single-valued only because
-- `assert_snapshot_windows_do_not_overlap` holds, and that test is `error`. If
-- the invariant ever breaks the intended failure mode is that test failing,
-- not this join quietly doubling a row — so a defensive dedup would hide the one
-- signal that matters. See the header on the interval predicate.
asof_attr as (

    select
        l.employee_id,
        l.scheduled_date,
        l.location_id,
        l.department,
        l.full_name,
        l.job_title,
        l.status,
        l.scheduled_hours,
        l.actual_hours_worked,
        l.scheduled_labor_cost,
        l.actual_labor_cost,
        l.daily_revenue,
        l.current_hourly_rate,
        snap.hourly_rate               as asof_hourly_rate,
        snap.job_title                 as asof_job_title,
        snap.department                as asof_department,
        snap.location_id               as asof_location_id,
        snap.status                    as asof_status,
        snap.hire_date                 as asof_hire_date,
        snap.termination_date          as asof_termination_date,
        snap.dbt_valid_from            as asof_valid_from,
        snap.dbt_valid_to              as asof_valid_to,

        -- The restated costs are computed HERE, once, rather than in the final
        -- select list. Postgres does not allow a select-list alias to be used by
        -- another expression in the SAME select list, and four expressions
        -- downstream need these two numbers (the delta, the ratio, the revenue
        -- share, and the output columns) — so computing them in a CTE is what
        -- keeps the arithmetic in ONE place instead of copy-pasted five times
        -- with a rounding bug waiting in one of them. NULL where the snapshot
        -- does not cover the date: not zeros, and not equal to the current-basis
        -- figures. The shape is `hours * asof rate`, rounded to 2dp, so a
        -- consumer can reproduce either number from the columns beside it.
        case
            when snap.hourly_rate is not null
            then round(l.scheduled_hours * snap.hourly_rate, 2)
        end                                 as asof_scheduled_labor_cost,
        case
            when snap.hourly_rate is not null
            then round(l.actual_hours_worked * snap.hourly_rate, 2)
        end                                 as asof_actual_labor_cost
    from labor l
    left join {{ ref('snap_employees') }} snap
        on  snap.employee_id = l.employee_id
        and snap.dbt_valid_from <= l.scheduled_date
        and (l.scheduled_date < snap.dbt_valid_to or snap.dbt_valid_to is null)
),

final as (
    select
        a.employee_id,
        a.scheduled_date,
        a.location_id,
        a.full_name,
        -- Which basis produced this row: 'asof' when the snapshot covers the
        -- day, 'current_only' when it does not. Named rather than left as a
        -- null test so a consumer can filter on it and a dashboard can show it.
        case
            when a.asof_hourly_rate is not null then 'asof'
            else 'current_only'
        end                                     as rate_source,
        (a.asof_hourly_rate is not null)       as has_asof_rate,

        -- The two bases, side by side.
        a.current_hourly_rate,
        a.asof_hourly_rate,
        a.asof_job_title                       as job_title,
        a.asof_department                      as department,
        a.asof_status                          as status,

        a.scheduled_hours,
        a.actual_hours_worked,
        a.scheduled_labor_cost                 as current_scheduled_labor_cost,
        a.actual_labor_cost                    as current_actual_labor_cost,

        -- The restated costs come straight from asof_attr (computed there, once
        -- — see the comment on that CTE for why they are not inlined here).
        -- NULL where the snapshot does not cover the date (see the header).
        a.asof_scheduled_labor_cost,
        a.asof_actual_labor_cost,

        -- THE HEADLINE NUMBER: what the restatement changes. Positive = today's
        -- attributes make that day look more expensive than the rate that
        -- actually applied on it (a raise since); negative = the reverse.
        case
            when a.asof_actual_labor_cost is not null
            then round(a.actual_labor_cost - a.asof_actual_labor_cost, 2)
        end                                     as restatement_delta,

        case
            when a.asof_actual_labor_cost is not null
             and a.asof_actual_labor_cost <> 0
            then round(a.actual_labor_cost / a.asof_actual_labor_cost, 4)
        end                                     as current_to_asof_cost_ratio,

        a.daily_revenue,
        -- Labor as a share of store revenue, restated. Null-safe: the original
        -- mart already tolerates a null/zero revenue day.
        case
            when a.asof_actual_labor_cost is not null and a.daily_revenue > 0
            then round(a.asof_actual_labor_cost / a.daily_revenue * 100, 3)
        end                                     as asof_labor_pct_of_revenue,

        -- Employment state as the SCD2 history saw it on that day. A scheduled
        -- day AFTER a termination is measurable today (47 such rows on the test
        -- slot) and is exactly the kind of row a restatement should be able to
        -- explain rather than merely flag.
        a.asof_hire_date,
        a.asof_termination_date,
        (a.asof_termination_date is not null
            and a.asof_termination_date < a.scheduled_date)  as scheduled_after_termination,

        a.asof_valid_from,
        a.asof_valid_to
    from asof_attr a
)

select * from final
order by scheduled_date desc, abs(coalesce(restatement_delta, 0)) desc, employee_id