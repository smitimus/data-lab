-- Contact-centre agents and staff: one row per employee.
--
-- `department` is the contact-centre domain (agent|team_lead|qa|training|
-- management), NOT grocery's (bakery|deli|meat|produce|warehouse|transport|
-- store|management). Joining support activity to grocery's stg_employees would
-- silently match `management` and nothing else — which is why these two models
-- are separate and must stay that way.
--
-- `aht_factor` is the individual's handle-time multiplier (1.00 = the queue's
-- own pace) and is the column that lets a scorecard separate a slow agent from a
-- slow queue. `skill_groups` is the comma-separated set of queue codes the agent
-- is qualified for, which is what makes "was this agent qualified for this
-- queue?" answerable.
--
-- BOTH WERE UNSTAGEABLE UNTIL verisim t_d2f7dae5 — `hr.employees` had the columns
-- (schema.sql:54-55) and /support/hr/employees projected neither (measured on dev
-- 2026-10-04) — and both are now served. They are guarded by `_has_column` on the
-- source side, so grocery/gas-station OMIT the keys rather than publishing NULLs;
-- this model is the SUPPORT project, so the columns are always present once the
-- ingest has run against an API build from that merge or later. A raw table
-- loaded by an older build simply does not have them, and this model then fails
-- loudly on a missing column rather than silently staging NULLs.
--
-- Measured on the CT106 support source (2026-11-22): 225 of 258 employees carry a
-- non-empty `skill_groups`, and 149 of 258 a non-default `aht_factor` (0.81-1.35),
-- so both are real signal and not a constant column.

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
        skill_groups,
        -- Empty string vs NULL: the source writes '' for an agent with no
        -- qualified queue, so `is not null` alone would call every agent skilled.
        nullif(btrim(skill_groups), '')          as skill_groups_clean,
        (nullif(btrim(skill_groups), '') is not null)  as has_skill_groups,
        aht_factor::numeric(6,3)                 as aht_factor,
        (termination_date is null)               as is_active,
        _sdc_extracted_at::timestamp             as _extracted_at
    from source
)

select * from renamed