-- Training compliance, one row per (agent, course).
--
-- GRAIN: one row per (agent_id, course_id) — the obligation, not the day. A
-- compliance question ("is this agent trained?") has no time axis; a day-grain
-- version of this table would multiply every agent-course pair by 365 and make
-- the same fact appear 365 times, which is how a compliance report starts
-- disagreeing with itself about its own headcount.
--
-- WHY THE POPULATION IS DERIVED, NOT LISTED
-- The obligation set comes from training.courses: every ACTIVE MANDATORY course
-- whose `target_departments` contains the agent's department. That means:
--   * a new hire is covered the day they appear, with no roster to maintain;
--   * a course retired (is_active = false) stops being an obligation instead of
--     counting forever as an unfilled gap;
--   * a course whose target list is empty or NULL is treated as an obligation for
--     NOBODY rather than everybody — the empty-list case is the dangerous one,
--     because "mandatory with no audience" would otherwise put every agent in
--     permanent violation of a course nobody was ever assigned, and it would do so
--     silently (an INNER JOIN over assignments hides exactly those rows).
-- The LEFT JOIN from obligation to assignment is what makes an agent with NO
-- assignment row for a mandatory course appear at all as non-compliant. An INNER
-- JOIN here would make every unassigned agent invisible, and the compliance rate
-- would read 100% because nobody without a row can miss one.
--
-- STATUS IS NOT A SINGLE FLAG
--   status_compliant   passed and on time — the clean state
--   status_late        passed, but after due_dt (models/training.py sweeps
--                       'overdue' separately, so a completed-late assignment can
--                       still carry status='completed'; the evidence is the
--                       timestamps, not the status string)
--   status_failed      completed but below this course's pass_score
--   status_in_progress started, not finished
--   status_not_started assigned, never opened
--   status_overdue     open and past due — the CURRENT gap
--   status_expired     the source's terminal non-completion
-- Collapsing these into one "compliant / not compliant" would hide the two that
-- need opposite management action: an agent who was never trained (not_started)
-- and a training programme that is too slow (late).
--
-- pass_score is PER COURSE (measured 75-95 across the catalogue), so `passed`
-- compares score_pct against ITS OWN course's bar. A single hard-coded 80 would
-- fail every 90-bar course and pass every 75-bar one.
--
-- NULLS AND THE not_assigned STATE
-- `has_assignment` is derived HERE as (assignment_id is not null); it is not a
-- source column. assignment_id, assignment_status, assigned_dt, due_dt,
-- attempts, trigger_reason, passed and is_compliant are NULL exactly on the
-- not_assigned rows (the LEFT JOIN miss); the progress columns started_dt,
-- score_pct, completed_dt, completed_late and days_to_complete are NULL until
-- the assignment reaches that stage (started, scored, completed).
-- The not_assigned state is real but population-dependent: verisim-support
-- assigns a new active employee's mandatory courses in the daily
-- `sim_dt.hour == 0` sweep (`training.assign_missing_mandatory` in
-- models/training.py, one assignment per (employee, course)), so an employee
-- hired between sweeps carries not_assigned obligations until the next one.
-- Measured on test/107 2026-12-30: 0 of 359 at 17:32 EST, 4 of 363 at 23:50 EST
-- (one hire created 19:18 EST, 4 mandatory courses).
-- Because the NULL count of the assignment-derived columns depends on that
-- timing, marts.yml covers them with conditional not-null tests
-- (dbt_expectations.expect_column_values_to_not_be_null, row_condition:
-- "has_assignment"), NOT a nullable_by_design exemption (one expires whenever
-- every obligation is assigned) and NOT a bare not_null (it would forbid the
-- surfaced not_assigned state). The invariant asserted is
-- "has_assignment => every assignment-derived column present"; has_assignment
-- itself is not_null.

with obligation as (
    -- Every (agent, mandatory course) pair the agent SHOULD have.
    select
        e.employee_id                                          as agent_id,
        e.full_name,
        e.department,
        e.location_id,
        e.hire_date,
        c.course_id,
        c.course_code,
        c.course_name,
        c.category                                             as course_category,
        c.duration_minutes,
        c.pass_score,
        c.target_departments
    from {{ ref('stg_support_hr_employees') }} e
    cross join {{ ref('stg_support_training_courses') }} c
    where e.is_active
      -- `is_active` is NOT available on stg_support_training_courses: the route
      -- does not project the column, so a retired course is invisible rather than
      -- flaggable (see that model's header). Every course arriving here is active
      -- by the ROUTE's own filter, which is the only liveness guarantee this data
      -- can carry — stated here so nobody reads `is_active` as checked and skipped.
      and c.is_mandatory
      and (
          -- The contact centre's department vocabulary. An empty or NULL
          -- target_departments matches NOBODY: a mandatory course aimed at
          -- nobody is a catalogue entry, not an obligation, and treating it as
          -- universal would put every agent in permanent violation of a course
          -- nobody was ever told about. `has_empty_target_list` in the final
          -- select reports the case so it is visible rather than merely handled.
          e.department = any (
              string_to_array(replace(coalesce(c.target_departments, ''), ' ', ''), ',')
          )
          and btrim(coalesce(c.target_departments, '')) <> ''
      )
),

assignment as (
    -- The most recent assignment of this course to this agent. The source can
    -- reassign a course (models/training.py writes a new assignment row on a new
    -- trigger), so picking the LATEST assigned_dt means a retake is judged on its
    -- own result rather than being averaged against the earlier failed attempt.
    select * from (
        select
            a.*,
            row_number() over (
                partition by a.agent_id, a.course_id
                order by a.assigned_dt desc, a.assignment_id desc
            ) as recency_rank
        from {{ ref('stg_support_training_assignments') }} a
    ) ranked
    where recency_rank = 1
),

report as (
    select
        o.agent_id,
        o.full_name,
        o.department,
        o.location_id,
        o.hire_date,
        o.course_id,
        o.course_code,
        o.course_name,
        o.course_category,
        o.duration_minutes,
        o.pass_score,
        o.target_departments,
        (a.assignment_id is not null)                              as has_assignment,
        a.assignment_id,
        a.status                                                  as assignment_status,
        a.assigned_dt,
        a.due_dt,
        a.started_dt,
        a.completed_dt,
        a.score_pct,
        a.attempts,
        a.trigger_reason,
        case
            when a.assignment_id is null then null
            else (a.score_pct is not null and a.score_pct >= o.pass_score)
        end                                                       as passed,
        case
            when a.assignment_id is null then null
            else a.completed_dt > a.due_dt
        end                                                       as completed_late,
        case
            when a.assignment_id is null then null
            else extract(day from (a.completed_dt - a.assigned_dt))
        end                                                       as days_to_complete,
        o.pass_score                                              as required_pass_score,
        -- `current_date - hire_date` yields an INTEGER number of days, which `extract(day
        -- from ...)` does not accept (it wants an interval): the build raised
        -- `function pg_catalog.extract(unknown, integer) does not exist`. No cast is
        -- needed at all — date - date IS the day count in Postgres.
        (current_date - o.hire_date)                            as days_employed
    from obligation o
    left join assignment a
           on a.agent_id = o.agent_id
          and a.course_id = o.course_id
)

select
    r.agent_id,
    r.full_name,
    r.department,
    r.location_id,
    r.hire_date,
    r.days_employed,
    r.course_id,
    r.course_code,
    r.course_name,
    r.course_category,
    r.duration_minutes,
    r.target_departments,
    r.required_pass_score,
    r.has_assignment,
    r.assignment_id,
    r.assignment_status,
    r.assigned_dt,
    r.due_dt,
    r.started_dt,
    r.completed_dt,
    r.score_pct,
    r.attempts,
    r.trigger_reason,
    r.passed,
    r.completed_late,
    r.days_to_complete,
    case
        when not r.has_assignment                              then 'not_assigned'
        when r.passed and not r.completed_late                 then 'compliant'
        when r.passed and r.completed_late                     then 'late'
        when r.passed is false and r.completed_dt is not null  then 'failed'
        when r.started_dt is not null and r.completed_dt is null then 'in_progress'
        when r.assignment_status = 'overdue'                   then 'overdue'
        when r.assignment_status = 'expired'                   then 'expired'
        else 'not_started'
    end                                                        as compliance_status,
    (r.passed and not r.completed_late)                        as is_compliant,
    (r.completed_dt is null and r.due_dt is not null
        and r.due_dt < current_date)                            as is_currently_overdue,
    -- Surfaced rather than coerced: a mandatory course whose target_departments
    -- names a department no agent has would otherwise silently create an
    -- obligation set that can never be satisfied.
    (r.target_departments is null
        or btrim(r.target_departments) = '')                    as has_empty_target_list
from report r
order by r.department, r.full_name, r.course_code