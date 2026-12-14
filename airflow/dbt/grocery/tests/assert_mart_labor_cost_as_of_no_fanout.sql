{{ config(severity='error', tags=['post_marts']) }}
-- post_marts: refs a mart, so it must run AFTER run_marts (dbt_test_staging
-- excludes the tag; dbt_test_marts selects it). Untagged, the ones that also
-- ref a staging model were pulled into the staging test task by indirect
-- selection and compared fresh staging against the previous mart build;
-- the rest were in no DAG selection at all. Found by t_bd653ceb.

-- The snapshot-backed mart must not gain rows (t_0c0e5528).
--
-- `mart_labor_cost_as_of` LEFT JOINs `snap_employees` on a validity window. That
-- join is single-valued only while `assert_snapshot_windows_do_not_overlap`
-- holds. If it ever breaks, the point-in-time join FANS OUT: one employee-day
-- matches two versions and the mart silently doubles the money it reports, with
-- every per-row value individually plausible.
--
-- This is the consequence test, and it is deliberately written as a COUNT
-- COMPARISON rather than as a uniqueness test on (employee_id,
-- scheduled_date). Those two look equivalent and are not: the upstream
-- `mart_employee_cost` could itself acquire a duplicate employee-day row — it
-- carries no uniqueness test of its own — and a uniqueness assertion here would
-- then fail for a reason that has nothing to do with the snapshot, sending the
-- reader after the wrong model. Comparing the two row counts attributes the
-- failure to the direction that caused it: only the snapshot join can add rows.
--
-- The LEFT JOIN can only ever match fewer rows than it starts with, so
-- mart_rows <= upstream_rows is an invariant. The WHERE is what turns the count
-- comparison into a test: without it this query returns one row on every run and
-- fails every build. Both numbers are selected so the failure message shows the
-- magnitude of the fan-out without a second query.
--
-- ARM 2 — THE AS-OF BLOCK MUST NOT STAY EMPTY (t_09243da9). The mirrored hazard
-- of the one above: the LEFT JOIN can match ZERO rows, and then every `asof_*`
-- column is NULL, `rate_source` is 'current_only' for every row and
-- `has_asof_rate` is false everywhere — with every dbt test green, because no
-- test names those columns. On a freshly repopulated slot that state is CORRECT
-- (the snapshot holds no history from before its first run, so it covers no
-- labour day; measured: 0 of 1,539 rows), which is why it cannot be asserted
-- away outright. What can be asserted is the CONTRADICTION:
--
--   a snapshot version covers this labour day, yet the mart says it does not.
--
-- The predicate below is the model's own window, evaluated independently. A row
-- it returns means the join failed to bind where it should have — a stale mart,
-- a changed join, or a snapshot the mart never saw — not an empty snapshot. The
-- `exists` half keeps source orphans (a schedule for an employee HR has no row
-- for) out of the failure: those are NULL on both sides and are
-- `mart_employee_cost`'s problem, not this join's.
--
-- This arm is VACUOUS on a fresh slot (no version covers any labour day) and
-- de-vacuums by itself one day after the snapshot's first run. A green here
-- therefore means "nothing that should have matched was missed", not "the
-- as-of block is populated" — read `has_asof_rate` on the mart for that.
select
    'fan_out'                                   as failure_kind,
    upstream_rows::text                         as context_a,
    mart_rows::text                             as context_b
from (
    select
        (select count(*) from {{ ref('mart_employee_cost') }})     as upstream_rows,
        (select count(*) from {{ ref('mart_labor_cost_as_of') }})  as mart_rows
    where (select count(*) from {{ ref('mart_labor_cost_as_of') }})
          > (select count(*) from {{ ref('mart_employee_cost') }})
) as f

union all

-- ARM 2: a day the snapshot covers must be priced as-of (see the header).
select
    'asof_missing_where_snapshot_covers'        as failure_kind,
    m.employee_id                               as context_a,
    m.scheduled_date::text                      as context_b
from {{ ref('mart_labor_cost_as_of') }} m
where not m.has_asof_rate
  and exists (
      select 1
      from {{ ref('snap_employees') }} s
      where s.employee_id = m.employee_id
        and s.dbt_valid_from <= m.scheduled_date
        and (m.scheduled_date < s.dbt_valid_to or s.dbt_valid_to is null)
  )