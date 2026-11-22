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
select
    (select count(*) from {{ ref('mart_employee_cost') }})     as upstream_rows,
    (select count(*) from {{ ref('mart_labor_cost_as_of') }})  as mart_rows
where (select count(*) from {{ ref('mart_labor_cost_as_of') }})
      > (select count(*) from {{ ref('mart_employee_cost') }})