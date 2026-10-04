-- ACD voice service levels, one row per (day, queue).
--
-- GRAIN: one row per (offered_date, queue_id).
--
-- THE THREE THINGS THIS MART EXISTS TO NOT GET WRONG
--
-- 1. Abandoned calls stay in the denominator of speed of answer.
--    An abandoned call has connect_dt IS NULL. Average speed of answer computed
--    over ANSWERED calls only is the standard ACD vanity metric: it describes the
--    people who were lucky enough to be picked up, and improves as abandonment
--    rises. Both denominators are reported —
--      avg_speed_of_answer_seconds        over every OFFERED call that connected
--      avg_speed_of_answer_offered_seconds over every OFFERED call, with the
--                                        unconnected ones treated as having waited
--                                        until they gave up (offered_dt -> end_dt)
--    so the two can be compared. The second is the number a customer experiences.
--
-- 2. Queue wait and answer time are different measurements and both are here.
--    `wait_seconds` is the source's own ACD queue-wait. `speed_of_answer_seconds`
--    is offered_dt -> connect_dt, which additionally contains the ring time. A
--    mart that reports one and calls it "wait" is measuring whichever one it
--    happened to pick; the reconciliation between them is
--    `avg_answer_minus_queue_wait_seconds`.
--
-- 3. Resolution is the source's disposition, and 'follow_up_ticket' is NOT a
--    resolution. The disposition set is resolved, follow_up_ticket, transferred,
--    voicemail, abandoned_customer, abandoned_timeout. Counting follow_up_ticket as
--    resolved would claim the contact centre solved it on the phone, when the
--    source is recording that a ticket was raised — i.e. that the customer had to
--    contact the business again. It is reported in its own column and subtracted
--    from the resolution rate.
--
-- Note also that `abandoned = true` and `disposition` are not redundant: the
-- source sets abandoned for abandoned_timeout (the caller rang off during the
-- ring) and abandoned_customer (the caller rang off in the queue), and both are
-- abandoned for service-level purposes. `disposition` resolves only 'resolved'.

with calls as (
    select
        c.offered_date                                        as offered_date,
        c.queue_id,
        c.queue_code,
        c.call_id,
        c.direction,
        c.disposition,
        c.abandoned,
        c.has_ticket,
        c.was_transferred,
        c.was_connected,
        c.wait_seconds,
        c.talk_seconds,
        c.hold_seconds,
        c.hold_count,
        c.after_call_work_seconds,
        c.speed_of_answer_seconds,
        c.handle_seconds,
        -- How long the caller was actually in the system before giving up. For an
        -- abandoned call this is the wait they experienced; for an answered call
        -- it is the answer time. One column, so no row can be silently excluded
        -- from a service-level denominator.
        case
            when c.connect_dt is null then extract(epoch from (c.end_dt - c.offered_dt))
            else extract(epoch from (c.connect_dt - c.offered_dt))
        end                                                 as offered_to_contact_seconds
    from {{ ref('stg_support_voice_calls') }} c
),

daily as (
    select
        offered_date,
        queue_id,
        any_value(queue_code)                                as queue_code,

        -- Volume
        count(*)                                             as calls_offered,
        count(*) filter (where direction = 'inbound')        as calls_inbound,
        count(*) filter (where direction = 'outbound')       as calls_outbound,

        -- Answer / abandon
        count(*) filter (where was_connected)                as calls_answered,
        count(*) filter (where abandoned)                    as calls_abandoned,
        round(100.0 * count(*) filter (where abandoned)
              / nullif(count(*), 0), 2)                      as abandonment_pct,

        -- Speed of answer: connected calls, then ALL offered calls
        round(avg(speed_of_answer_seconds)
              filter (where speed_of_answer_seconds is not null)::numeric, 1)
                                                             as avg_speed_of_answer_seconds,
        round(avg(offered_to_contact_seconds)::numeric, 1)   as avg_speed_of_answer_offered_seconds,
        round(percentile_cont(0.80) within group (
              order by offered_to_contact_seconds)::numeric, 1)
                                                             as p80_offered_seconds,

        -- Queue wait, the source's own ACD number
        round(avg(wait_seconds)::numeric, 1)                 as avg_queue_wait_seconds,
        round(percentile_cont(0.80) within group (
              order by wait_seconds)::numeric, 1)            as p80_queue_wait_seconds,

        -- Talk / hold / ACW / handle
        round(avg(talk_seconds)::numeric, 1)                 as avg_talk_seconds,
        round(avg(hold_seconds)::numeric, 1)                 as avg_hold_seconds,
        round(avg(after_call_work_seconds)::numeric, 1)      as avg_acw_seconds,
        round(avg(handle_seconds)::numeric, 1)               as avg_handle_seconds,
        round(sum(talk_seconds)::numeric / 60, 1)            as talk_minutes,
        round(sum(handle_seconds)::numeric / 60, 1)          as handle_minutes,

        -- Resolution, by disposition
        count(*) filter (where disposition = 'resolved')    as calls_resolved,
        count(*) filter (where disposition = 'follow_up_ticket') as calls_follow_up_ticket,
        count(*) filter (where was_transferred)              as calls_transferred,
        count(*) filter (where disposition = 'voicemail')    as calls_voicemail,
        count(*) filter (where abandoned)                    as calls_abandoned_by_disposition,
        count(*) filter (where has_ticket)                   as calls_with_follow_up_ticket,

        -- Handoffs and repeat contacts
        count(*) filter (where was_transferred or has_ticket) as calls_with_second_contact
    from calls
    group by 1, 2
)

select
    d.offered_date,
    d.queue_id,
    d.queue_code,
    d.calls_offered,
    d.calls_inbound,
    d.calls_outbound,
    d.calls_answered,
    d.calls_abandoned,
    d.abandonment_pct,
    d.avg_speed_of_answer_seconds,
    d.avg_speed_of_answer_offered_seconds,
    d.p80_offered_seconds,
    d.avg_queue_wait_seconds,
    d.p80_queue_wait_seconds,
    -- The measurement disagreement, made visible instead of resolved by picking
    -- whichever number reads better.
    round(d.avg_speed_of_answer_seconds - d.avg_queue_wait_seconds, 1)
                                                             as avg_answer_minus_queue_wait_seconds,
    d.avg_talk_seconds,
    d.avg_hold_seconds,
    d.avg_acw_seconds,
    d.avg_handle_seconds,
    d.talk_minutes,
    d.handle_minutes,
    d.calls_resolved,
    d.calls_follow_up_ticket,
    d.calls_transferred,
    d.calls_voicemail,
    d.calls_abandoned_by_disposition,
    d.calls_with_follow_up_ticket,
    d.calls_with_second_contact,
    round(100.0 * d.calls_resolved / nullif(d.calls_answered, 0), 2)
                                                             as resolution_pct,
    -- Same rate with follow_up_ticket treated as NOT resolved, because a raised
    -- ticket is a customer contacting the business again.
    round(100.0 * (d.calls_resolved - d.calls_follow_up_ticket)
          / nullif(d.calls_answered, 0), 2)                 as strict_resolution_pct
from daily d
order by d.offered_date desc, d.calls_offered desc