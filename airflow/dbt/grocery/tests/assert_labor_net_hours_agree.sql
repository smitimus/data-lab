{{ config(severity='error', tags=['post_marts']) }}
-- post_marts: refs a mart, so it must run AFTER run_marts (dbt_test_staging
-- excludes the tag; dbt_test_marts selects it). Untagged, the ones that also
-- ref a staging model were pulled into the staging test task by indirect
-- selection and compared fresh staging against the previous mart build;
-- the rest were in no DAG selection at all. Found by t_bd653ceb.

-- Critical tier (severity: error from dbt_project.yml).
--
-- The two models that both publish "net hours worked" for an employee-day must
-- agree. `intermediate.int_hr_labor_enriched` feeds the compliance mart (late /
-- overtime / break-compliance flags) and `mart.mart_attendance_summary` is the
-- mart the semantic layer exposes. They used to disagree by exactly the day's
-- break time — int_hr_labor_enriched carried the raw clock_out - clock_in under
-- a name documented as net, invisible while realtime days carried no breaks at
-- all, and a systematic 0.5h / ~6% employee_cost overstatement as soon as the
-- source model made realtime days carry them (verisim t_ca6642e0, data-lab
-- t_a965bdb0 — measured on the dev slot: 81 of 81 employee-days on the
-- backfill day 2026-09-20 disagreed, by -0.5003h, before the fix).
--
-- One source of disagreement is excluded on purpose:
-- mart_attendance_summary adds 24h when the day's last clock_out is at or before
-- its first clock_in (its midnight-crossover case). That term only ever fires on
-- an INVERTED pair — the old realtime shape, which the current source model
-- cannot write again but which history still holds (2026-09-21 … 09-30 on the
-- dev slot; 23.98h "shifts"). Comparing those rows would fail forever on data no
-- rebuild can change, so this test leans on the ordering instead:
-- `clock_out_at > clock_in_at` is exactly the condition under which the mart's
-- crossover term is 0 — the rows where the two nets must be equal.
--
-- mart_attendance_summary rounds its hours to numeric(5,2) (the clocked span and the
-- break sum, each to 2 decimals) and int_hr_labor_enriched does not, so the tolerance
-- is one rounding step per rounded term plus headroom: measured worst case on the test
-- slot with the fix in place is 0.0069h, while the smallest real drift this can hide —
-- one 30-minute break pair not netted out — is 0.5h, 25x the tolerance.
select
    i.employee_id,
    i.scheduled_date,
    i.location_id,
    i.net_hours_worked                          as int_hr_net_hours,
    a.net_hours_worked                          as attendance_summary_net_hours,
    (i.net_hours_worked - a.net_hours_worked)   as difference
from {{ ref('int_hr_labor_enriched') }} i
join {{ ref('mart_attendance_summary') }} a
  on a.employee_id = i.employee_id
 and a.event_date  = i.scheduled_date
 and a.location_id = i.location_id
where i.net_hours_worked is not null
  and a.net_hours_worked is not null
  and a.clock_out_at > a.clock_in_at
  and abs(i.net_hours_worked - a.net_hours_worked) > 0.02
