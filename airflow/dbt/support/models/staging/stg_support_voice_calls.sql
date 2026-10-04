-- Voice ACD call detail records: one row per call.
--
-- The timestamp ladder is why this table needs care:
--   offered_dt -> queued_dt -> ring_dt -> connect_dt -> end_dt
--
-- For a speed-of-answer measurement use offered_dt -> connect_dt. Using
-- queued_dt -> connect_dt silently drops the queueing delay, which is the part a
-- service level is actually about. `wait_seconds` is carried as the source states
-- it, and mart_support_voice_service_level reports BOTH so the two can be compared
-- rather than one of them trusted blind.
--
-- An ABANDONED call has connect_dt IS NULL and is the numerator of the abandonment
-- rate. It is still a real offered interaction and must stay in the denominator of
-- average speed of answer — excluding it would report an answer time for calls
-- nobody answered, which is the most flattering way to present an ACD.
--
-- `disposition` is a closed set (resolved, follow_up_ticket, transferred,
-- voicemail, abandoned_customer, abandoned_timeout) and `has_ticket` marks the
-- post-call follow-up ticket. Together they are the phone channel's
-- first-contact-resolution signal, which is otherwise observable only for chat.
--
-- handle_seconds is end_dt - connect_dt and INCLUDES after-call work, because the
-- source does not insert an ACW stamp: there is no end-of-ACW column. A caller
-- hung up at connect+30s and the agent typed for another 40s shows talk_seconds
-- 30 / after_call_work_seconds 40 / handle_seconds 70. Anything billed as handle
-- time must use this column; anything quoted as talk time must use talk_seconds.

with source as (
    select * from {{ source('raw_voice', 'calls') }}
),

renamed as (
    select
        call_id::uuid                           as call_id,
        queue_id::uuid                          as queue_id,
        queue_code,
        customer_id::uuid                       as customer_id,
        agent_id::uuid                          as agent_id,
        transferred_to_queue_id::uuid           as transferred_to_queue_id,
        direction,
        offered_dt::timestamp                   as offered_dt,
        queued_dt::timestamp                    as queued_dt,
        ring_dt::timestamp                      as ring_dt,
        connect_dt::timestamp                   as connect_dt,
        end_dt::timestamp                       as end_dt,
        wait_seconds::int                       as wait_seconds,
        talk_seconds::int                       as talk_seconds,
        hold_seconds::int                       as hold_seconds,
        hold_count::int                         as hold_count,
        after_call_work_seconds::int            as after_call_work_seconds,
        abandoned::bool                         as abandoned,
        disposition,
        has_ticket::bool                        as has_ticket,
        recording_url,
        scenario_tag,
        (agent_id is not null)                  as was_answered,
        (connect_dt is not null)                as was_connected,
        (transferred_to_queue_id is not null)   as was_transferred,
        (after_call_work_seconds::int > 0)      as has_after_call_work,
        case
            when connect_dt is null then null
            else greatest(0, extract(epoch from (connect_dt::timestamp
                                                 - offered_dt::timestamp)))
        end                                     as speed_of_answer_seconds,
        case
            when connect_dt is null or end_dt is null then null
            else greatest(0, extract(epoch from (end_dt::timestamp
                                                 - connect_dt::timestamp)))
        end                                     as handle_seconds,
        offered_dt::date                        as offered_date,
        _sdc_extracted_at::timestamp            as _extracted_at
    from source
)

select * from renamed