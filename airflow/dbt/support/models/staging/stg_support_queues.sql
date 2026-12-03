-- Service queues: one row per queue.
--
-- sla_hours is the contractual response target; avg_resolve_hours is the queue's
-- observed mean time-to-resolve. mart_support_ticket_sla measures resolve time
-- against the former and reports the latter as the yardstick, because a queue can
-- meet its SLA and still be slow, or breach it while being fast for its type.

with source as (
    select * from {{ source('raw_support', 'queues') }}
),

renamed as (
    select
        queue_id::uuid                          as queue_id,
        code                                    as queue_code,
        name                                    as queue_name,
        description,
        sla_hours::int                          as sla_hours,
        avg_resolve_hours::numeric(6,2)         as avg_resolve_hours,
        is_active::bool                         as is_active,
        _sdc_extracted_at::timestamp            as _extracted_at
    from source
)

select * from renamed