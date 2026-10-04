-- Training courses: one row per course.
--
-- `is_active` IS NOT STAGED, and the compliance mart depends on that gap being
-- handled explicitly. `training.courses` has the column (schema.sql:260) but the
-- /support/training/courses route does not project it — verified against the live
-- route's key list on dev 2026-10-04. The route does hard-filter on
-- `is_active = TRUE`, so every row this model receives is active BY THE ROUTE'S
-- OWN DEFINITION; a retired course is invisible rather than flagged. That is why
-- mart_support_training_compliance cannot compute "retired courses are no longer
-- obligations" from this data and instead treats every course it receives as
-- live. Filed for verisim: the route should project is_active (and honour
-- active_only=false) so a retirement is visible instead of silent.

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
        target_departments,
        _sdc_extracted_at::timestamp            as _extracted_at
    from source
)

select * from renamed