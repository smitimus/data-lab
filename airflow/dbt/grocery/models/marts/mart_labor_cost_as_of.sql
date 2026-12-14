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
-- Comparing the two directly promotes the date to midnight in the session zone,
-- and the DIRECTION of the two comparisons is what decides the boundary day —
-- read this before "simplifying" the predicate:
--
--   * A version's own START DAY is NOT covered by that version. A version that
--     begins at 02:04 on day D fails `dbt_valid_from <= scheduled_date` for D
--     (02:04 <= 00:00 is false), so D is priced by whichever version was open at
--     midnight — the pre-change one, whose `dbt_valid_to` is 02:04 on D and so
--     still satisfies `scheduled_date < dbt_valid_to`. A raise effective 02:04 on
--     D therefore restates from D+1, never from D, and no day is covered twice.
--   * The FIRST version has no predecessor, so its start day is covered by
--     nothing at all. That is the one day this join structurally cannot price,
--     and on a fresh instance it is the deploy day plus every day before it.
--
-- `assert_mart_labor_cost_as_of_no_fanout` carries the mirrored assertion: any
-- labour day a snapshot version actually covers must have matched, so a join
-- that stops binding fails that test instead of publishing an empty block. That
-- is what makes the accepted all-NULL reading in `data-tests/rules.json` safe.
--
-- MEASURED ON A FRESHLY REPOPULATED SLOT (pr-1/140, 2026-12-14): `snap_employees`
-- held 118 versions whose earliest `dbt_valid_from` was 2026-12-14 02:04:48-05,
-- the labour grain covered 2026-11-16..2026-12-12, and 0 of 1,539 rows matched —
-- 1,539 rows of `rate_source = 'current_only'`, every `asof_*` column NULL and
-- `has_asof_rate = false`. That is this model working as designed, not a join
-- that never bound: no snapshot can hold history from before its first run, and
-- on a slot repopulated today every labour day predates it. The block shrinks by
-- one day per day of running — the first labour day on or after the first
-- version's start is the first `rate_source = 'asof'` row.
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
        -- The as-of ATTRIBUTES keep the `asof_` prefix. They were published
        -- under the bare names `job_title` / `department` / `status` until
        -- t_09243da9, which reads as "current" beside `current_hourly_rate` —
        -- the exact confusion this mart exists to remove — and none of the three
        -- names matched the column list in `marts.yml`, so the documented
        -- columns were not the published ones. Nothing in the stack selected
        -- them (the only consumer is prose in `exposures.yml`), so the rename is
        -- a correction rather than a break.
        a.asof_job_title,
        a.asof_department,
        a.asof_status,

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