-- Chat transcripts: one row per message.
--
-- sender_type is customer|agent|system, and the SYSTEM rows matter: the source
-- emits a "Chat started — routed to agent via <Queue>" message as the first row of
-- a session (measured live on dev 2026-10-04). Counting messages to measure
-- conversation length without excluding sender_type='system' overstates every
-- session by exactly its number of system events, so `is_conversation_message`
-- exists and every message-volume measure must use it.
--
-- sender_id is NULL for customer AND system messages. That asymmetry is why first
-- response is derived as "the earliest AGENT message" (is_from_agent), never as
-- "the first row whose sender_id is not null" — the latter would attribute the
-- routing system banner to an agent.

with source as (
    select * from {{ source('raw_chat', 'messages') }}
),

renamed as (
    select
        message_id::uuid                        as message_id,
        session_id::uuid                        as session_id,
        sender_type,
        sender_id::uuid                         as sender_id,
        body,
        sent_dt::timestamp                      as sent_dt,
        (sender_type in ('customer', 'agent'))  as is_conversation_message,
        (sender_type = 'agent')                 as is_from_agent,
        (sender_type = 'customer')              as is_from_customer,
        sent_dt::date                           as sent_date,
        _sdc_extracted_at::timestamp            as _extracted_at
    from source
)

select * from renamed