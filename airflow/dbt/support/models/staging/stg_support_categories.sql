-- Ticket categories: one row per (queue, category).
--
-- `queue_code` comes from the route's own join, not from a re-join here, so this
-- view carries the code without depending on stg_support_queues being loaded
-- first. `severity` is low|normal|high|critical and is a property of the category
-- — what KIND of problem — distinct from a ticket's `priority`, which is how
-- urgent THIS ticket is.

with source as (
    select * from {{ source('raw_support', 'categories') }}
),

renamed as (
    select
        category_id::uuid                       as category_id,
        queue_id::uuid                          as queue_id,
        queue_code,
        name                                    as category_name,
        severity,
        is_active::bool                         as is_active,
        _sdc_extracted_at::timestamp            as _extracted_at
    from source
)

select * from renamed