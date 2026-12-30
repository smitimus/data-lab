{{ config(severity='error') }}

-- assert_raw_trading_day_has_a_punch_stream  (t_c44e95bd, mirrors verisim SEMA-35)
--
-- THE DEFECT THIS GUARDS
-- A completed trading day with sales must have a punch stream. `timeclock.events`
-- has no FK edge to `pos.transactions`, so the retention prune (§3c family, §3d
-- chain) could hold a day's SALES back while deleting the same day's PUNCHES as
-- soon as the cutoff passed it: a return inside the window pins the old sale, the
-- chain rule pins the member's newer ledger rows and their transactions, and the
-- punches were already gone. Measured on test/107, 2026-12-30: 13 punch-less
-- trading days in the RAW layer, `raw_pos.transactions` 2026-11-15 … 2026-11-27
-- (8, 4, 6, 27, 68, 51, 44, 102, 191, 377, 905, 548, 1,611 rows) against
-- `raw_timeclock.events` min `event_dt` = 2026-11-28 00:07, while prod/109 had 0.
-- data-lab's dbt suite asserted nothing about this direction, so the EDW stayed
-- green on a band that verisim's own SEMA-35 was reporting above its floor.
--
-- THE PRUNE IS FIXED (data-lab dea611f, t_f87dd254): `raw_timeclock.events`
-- declares `day_hold_with: raw_pos.transactions`, the partner is deleted first and
-- a day's punches are only deleted once the day has no sale left. This test is the
-- EDW-side mirror of SEMA-35, so a future regression of that rule fails the build
-- here instead of being found only by verisim's harness. docs/RETENTION.md §3e-bis.
--
-- THE INVARIANT (same business day, NOT ±N days)
-- For every completed business day D on or after `punchless_day_since` that still
-- has ≥1 `raw_pos.transactions` row, D has ≥1 `raw_timeclock.events` row. A punch
-- on a neighbouring day does not satisfy it: the prune works day by day, so a
-- tolerance would hide exactly the half day a bad cutoff deletes. Rows returned
-- are the offending days; a clean slot returns 0 rows.
--
-- THE DAY GRAIN IS EXPLICIT — America/New_York
-- Both date columns are TEXT in the raw landzone and are ISO-8601 strings written
-- by the source API, so the guard is the same regex-before-cast the retention
-- prune applies (`apply_retention.date_expr`): a value that does not start with a
-- date casts to NULL instead of throwing `invalid input syntax for type timestamp`
-- on the whole table. (The staging models cast bare `::timestamptz`; reading the
-- raw tables directly here is what needs the guard.) The business day is then
-- taken in America/New_York explicitly — `AT TIME ZONE` — not the session's
-- `::date`, which would put the boundary at 19:00 local under a UTC session. This
-- is the same zone `cutoff_sql` / `day_hold_guard_sql` use on the prune side.
-- A row whose date does not parse therefore has a NULL business day and is not
-- compared (fail-open, the same direction date_expr takes); it can never be a
-- sale day that hides a missing punch stream.
--
-- WHAT IS OUT OF SCOPE, AND WHY
--  * Today (`business_day < (now() AT TIME ZONE 'America/New_York')::date`). The
--    two feeds are read at different instants inside an open day, so a sale can
--    land minutes before the day's punches are read — the same completed-day rule
--    `assert_timeclock_pairs` and SEMA-35 apply.
--  * Days before the floor var `punchless_day_since` (dbt_project.yml, default
--    2026-11-28). The prune-fix cannot resurrect the punches of the closed band
--    above (2026-11-15 … 2026-11-27 in raw) and it ages out on its own clock:
--    the latest `pos.returns` row referencing the source band is
--    `2026-12-11 23:30-05`, so `raw_pos`/`raw_timeclock` clear on the 2027-01-13
--    00:00 run. After that run this test at `1900-01-01` must return 0 rows and
--    the var can go to `1900-01-01` (the condition is in dbt_project.yml).
--  * A punch day with no sales. Valid: a business can be punched in without a
--    recorded sale. The invariant is one direction only.

with sales as (

    select
        (case when transaction_dt ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}'
              then (transaction_dt)::timestamptz end
              at time zone 'America/New_York')::date as business_day,
        count(*)                                   as sale_rows
    from {{ source('raw_pos', 'transactions') }}
    group by 1

),

punches as (

    select
        (case when event_dt ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}'
              then (event_dt)::timestamptz end
              at time zone 'America/New_York')::date as business_day,
        count(*)                                    as punch_rows
    from {{ source('raw_timeclock', 'events') }}
    group by 1

)

select
    s.business_day,
    s.sale_rows,
    coalesce(p.punch_rows, 0) as punch_rows
from sales s
left join punches p on p.business_day = s.business_day
where s.business_day >= '{{ var("punchless_day_since") }}'::date
  and s.business_day < (now() at time zone 'America/New_York')::date
  and coalesce(p.punch_rows, 0) = 0
order by s.business_day
