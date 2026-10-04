-- Live chat sessions: one row per session.
--
-- Chat's service level is response time, and sessions.first_response_dt is the
-- source's own claim about it. It is kept, but it is NOT trusted alone. The marts
-- derive first response from the message interleaving in stg_support_chat_messages
-- (the first sender_type='agent' row) and treat sessions.first_response_dt as the
-- source's own assertion, so the two can be compared instead of one silently
-- standing in for the other.
--
-- A session abandoned while `waiting` has agent_id IS NULL and a NULL
-- first_response_dt — which is correct and must stay NULL. Coalescing it to zero
-- would put "never answered" into an average as though it were "answered
-- instantly", the single easiest way to make a chat queue look healthy.

with source as (
    select * from {{ source('raw_chat', 'sessions') }}
),

renamed as (
    select
        session_id::uuid                        as session_id,
        queue_id::uuid                          as queue_id,
        queue_code,
        customer_id::uuid                       as customer_id,
        agent_id::uuid                          as agent_id,
        started_dt::timestamp                   as started_dt,
        first_response_dt::timestamp            as first_response_dt,
        ended_dt::timestamp                     as ended_dt,
        status,
        platform,
        transferred_to_ticket::bool             as transferred_to_ticket,
        message_count::int                      as message_count,
        wait_seconds::int                       as wait_seconds,
        duration_seconds::int                   as duration_seconds,
        scenario_tag,
        (agent_id is not null)                  as was_answered,
        (ended_dt is not null)                  as has_ended,
        (status in ('abandoned', 'transferred'))  as did_not_complete,
        case
            when first_response_dt is null then null
            else greatest(0, extract(epoch from (first_response_dt::timestamp
                                                 - started_dt::timestamp)))
        end                                     as first_response_seconds,
        case
            when ended_dt is null then null
            else greatest(0, extract(epoch from (ended_dt::timestamp
                                                 - started_dt::timestamp)))
        end                                     as session_seconds,
        started_dt::date                        as started_date,
        _sdc_extracted_at::timestamp            as _extracted_at
    from source
)

select * from renamed