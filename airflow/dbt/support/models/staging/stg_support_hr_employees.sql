-- Contact-centre agents and staff: one row per employee.
--
-- `department` is the contact-centre domain (agent|team_lead|qa|training|
-- management), NOT grocery's (bakery|deli|meat|produce|warehouse|transport|
-- store|management). Joining support activity to grocery's stg_employees would
-- silently match `management` and nothing else — which is why these two models
-- are separate and must stay that way.
--
-- `aht_factor` is the individual's handle-time multiplier (1.00 = the queue's
-- own pace) and is the column that would let a scorecard separate a slow agent
-- from a slow queue. IT IS NOT STAGED, and its absence is a source-side gap
-- worth naming rather than working around: `hr.employees` has both `skill_groups`
-- and `aht_factor` columns (schema.sql:54-55), but the /support/hr/employees
-- route projects neither — verified against the live route's key list on dev
-- 2026-10-04. So neither column can be staged from this API at all. Filed for
-- verisim; mart_support_agent_scorecard compares handle time to the per-day
-- MEDIAN across agents instead, which needs no per-agent target and is therefore
-- not blocked by the gap.
--
-- Consequence of `skill_groups` being absent: there is no routing-skill data, so
-- "was this agent qualified for this queue?" is not answerable from this source.
-- The mart reports what was handled, not what could be.

with source as (
    select * from {{ source('raw_support', 'hr_employees') }}
),

renamed as (
    select
        employee_id::uuid                        as employee_id,
        location_id::uuid                        as location_id,
        first_name,
        last_name,
        first_name || ' ' || last_name           as full_name,
        email,
        hire_date::date                          as hire_date,
        termination_date::date                   as termination_date,
        department,
        job_title,
        hourly_rate::numeric(8,2)                as hourly_rate,
        status,
        (termination_date is null)               as is_active,
        _sdc_extracted_at::timestamp             as _extracted_at
    from source
)

select * from renamed