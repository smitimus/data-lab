-- Course assignments: one row per (agent, course) assignment.
--
-- The status ladder is assigned -> in_progress -> completed|overdue, and the
-- generator drives it with three separate UPDATEs (models/training.py:217 sets
-- in_progress, :224 sets completed with a score, :232 sweeps the overdue). So
-- `overdue` is a state the source maintains by SWEEPING, not one a row passes
-- through on its way to completion — and an assignment can go overdue and then
-- still be completed afterwards.
--
-- That is why both flags exist and they are not interchangeable:
--   * is_overdue   open and past due                  -> the CURRENT compliance gap
--   * was_overdue  finished after its due_dt          -> a training-SPEED problem
-- Reporting only the first hides a queue that is chronically behind; reporting
-- only the second hides the population that is failing right now.
--
-- score_pct is compared against courses.pass_score (which is per course, not a
-- global 80) in the compliance mart, so `passed` there means "met ITS course's
-- bar" — a course with pass_score 90 and one with 75 are not the same threshold,
-- and a single hard-coded cutoff is the usual way a compliance report goes wrong.

with source as (
    select * from {{ source('raw_training', 'assignments') }}
),

renamed as (
    select
        assignment_id::uuid                     as assignment_id,
        agent_id::uuid                          as agent_id,
        course_id::uuid                         as course_id,
        course_code,
        course_name,
        assigned_dt::timestamp                  as assigned_dt,
        due_dt::timestamp                       as due_dt,
        started_dt::timestamp                   as started_dt,
        completed_dt::timestamp                 as completed_dt,
        status,
        score_pct::numeric(5,2)                 as score_pct,
        attempts::int                           as attempts,
        trigger_reason,
        (status = 'overdue')                    as is_overdue,
        (status = 'completed')                  as is_completed,
        (completed_dt is not null)              as has_completed,
        (status in ('assigned', 'in_progress'))  as is_open,
        case
            when completed_dt is not null and completed_dt > due_dt then true
            else false
        end                                     as was_overdue,
        case
            when completed_dt is null or assigned_dt is null then null
            else extract(epoch from (completed_dt::timestamp
                                     - assigned_dt::timestamp))
        end                                     as completion_seconds,
        -- `due_dt - assigned_dt` is text minus text otherwise. Cast on the
        -- operands, not on the projection alias, for the same reason as
        -- nps_bucket in stg_support_surveys.
        extract(day from (due_dt::timestamp - assigned_dt::timestamp))
                                                    as allotted_days,
        -- The source's two clocks, exposed unchanged. `assigned_dt` is business
        -- time and is backdated by the generator; `created_at` is when the row
        -- was written and `updated_at` bumps on every ladder step (in_progress,
        -- scored, completed, expired). An `overdue` assignment carries no
        -- business timestamp of its own, so `updated_at` is the ONLY column that
        -- says when that state arrived — which is why the ingest windows on it.
        created_at::timestamptz                 as created_at,
        updated_at::timestamptz                 as updated_at,
        _sdc_extracted_at::timestamp            as _extracted_at
    from source
)

select * from renamed