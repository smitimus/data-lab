-- Training courses: one row per course.
--
-- `is_active` IS STAGED as of verisim t_d2f7dae5, and what it can and cannot say
-- is worth stating precisely, because the temptation is to build a "retired
-- courses" cut that has no rows.
--
-- Before that merge, `training.courses` had the column (schema.sql:260) and
-- /support/training/courses did not project it while hard-filtering on it, so a
-- retired course was INVISIBLE rather than flagged — every row this model
-- received was active by the route's own definition. The route now projects the
-- column and takes an `is_active` selector, and the loader reads the default
-- (active) half.
--
-- MEASURED 2026-11-22: no generator path ever writes `is_active = FALSE`, so the
-- retired side is empty on every data dir. `is_active` is therefore TRUE on every
-- row TODAY, and the column is staged so that (a) the flag is visible instead of
-- a silent route filter, and (b) the day the generator grows a retirement path,
-- mart_support_training_compliance can subtract those courses from its obligation
-- set without another schema change. Do not build a chart whose series is
-- "retired courses": it will render empty, and that is the source's population,
-- not a pipeline bug.

with source as (
    select * from {{ source('raw_training', 'courses') }}
),

renamed as (
    select
        course_id::uuid                         as course_id,
        code                                    as course_code,
        name                                    as course_name,
        category,
        duration_minutes::int                   as duration_minutes,
        pass_score::numeric(5,2)                as pass_score,
        is_mandatory::bool                      as is_mandatory,
        -- `coalesce(..., true)`: a raw table loaded before the merge has no such
        -- column at all (this model would fail on the missing column, which is
        -- the honest error), while a row whose value is NULL is active — that is
        -- what the column's NOT NULL DEFAULT TRUE means in the source.
        coalesce(is_active::boolean, true)      as is_active,
        target_departments,
        _sdc_extracted_at::timestamp            as _extracted_at
    from source
)

select * from renamed
