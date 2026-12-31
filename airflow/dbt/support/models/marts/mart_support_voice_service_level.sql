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
-- 3. Resolution is the source's disposition, and the disposition set is a single
--    enum: resolved, follow_up_ticket, transferred, voicemail, abandoned_customer,
--    abandoned_timeout. A call is in exactly ONE of them, which is why the two
--    rates below are defined as a NAIVE/STRICT PAIR over the same denominator
--    rather than one rate with a subtraction bolted on:
--
--      resolution_pct        = (calls_resolved + calls_follow_up_ticket) / answered
--                              the generous reading: "handled on this call", which
--                              counts a raised follow-up ticket as handled
--      strict_resolution_pct = calls_resolved / answered
--                              the honest one: a follow_up_ticket means the source
--                              raised a ticket, i.e. the customer had to contact the
--                              business again
--
--    Therefore, by construction and row by row:
--      strict <= resolution, and resolution - strict = 100 * follow_up / answered.
--    An earlier version subtracted follow_up_ticket from calls_resolved while
--    resolution_pct already excluded it — double-counting the exclusion, able to go
--    negative, and presenting an arithmetic artifact as the follow-up effect.
--    `assert_support_resolution_rates_ordered` now pins the relation.
--
-- Note also that `abandoned = true` and `disposition` are not redundant: the
-- source sets abandoned for abandoned_timeout (the caller rang off during the
-- ring) and abandoned_customer (the caller rang off in the queue), and both are
-- abandoned for service-level purposes. `disposition` resolves only 'resolved'.

-- 4. DIRECTION: this mart BLENDS both directions, deliberately and visibly.
--    Since verisim t_d7b54aac (release 1.3.18) voice.calls carries both
--    direction='inbound' (queue offers, unchanged) and direction='outbound'
--    (agent-dialled callbacks triggered by an inbound contact that ended
--    abandoned, follow_up_ticket or voicemail). No schema change: the source's
--    CHECK already allowed both. Volume columns:
--
--      calls_offered   every call in the (day, queue) row, INBOUND + OUTBOUND
--                      (= calls_inbound + calls_outbound). Volume only.
--      calls_inbound   direction='inbound'  — the inbound queue offers
--      calls_outbound  direction='outbound' — agent-dialled callback attempts
--
--    The blended columns do NOT all share one denominator. Two populations exist
--    and this is the whole split:
--
--    ALL-OFFERED — every row in the (day, queue) group, INBOUND + OUTBOUND:
--      calls_offered, calls_abandoned, abandonment_pct,
--      avg_speed_of_answer_offered_seconds, p80_offered_seconds,
--      avg_queue_wait_seconds, p80_queue_wait_seconds, avg_talk_seconds,
--      avg_hold_seconds, avg_acw_seconds, talk_minutes, calls_resolved,
--      calls_follow_up_ticket, calls_transferred, calls_voicemail,
--      calls_abandoned_by_disposition, calls_with_follow_up_ticket,
--      calls_with_second_contact.
--
--    CONNECTED / ANSWERED — was_connected rows only (connected inbound calls +
--    answered outbound callbacks):
--      calls_answered, avg_speed_of_answer_seconds (non-NULL
--      speed_of_answer_seconds), resolution_pct, strict_resolution_pct (both
--      divide by calls_answered). avg_handle_seconds and handle_minutes
--      average / sum non-NULL handle_seconds only, so abandoned inbound calls
--      and unanswered callbacks (handle_seconds IS NULL there) drop out of
--      those two as well — connected calls only in practice.
--      avg_answer_minus_queue_wait_seconds subtracts the offered-population
--      avg_queue_wait_seconds from the connected-population
--      avg_speed_of_answer_seconds.
--
--    What that means, so nobody has to discover it from a dashboard:
--      * an outbound callback is NEVER abandoned (the source leaves
--        abandoned = false on every outbound row), so outbound rows widen
--        abandonment_pct's denominator without ever adding to its numerator:
--        abandonment_pct reads LOWER than an inbound-only queue abandonment
--        rate. The inbound-only reading is calls_abandoned / calls_inbound, and
--        the split columns are there so a consumer can compute it.
--      * an UNANSWERED callback (connect_dt IS NULL, disposition='voicemail',
--        end_dt = ring-out) is in calls_offered, abandonment_pct's denominator,
--        avg_speed_of_answer_offered_seconds (offered_dt -> end_dt),
--        avg_queue_wait_seconds and calls_voicemail. It is NOT in
--        calls_answered (was_connected), avg_speed_of_answer_seconds or either
--        resolution rate (both divide by calls_answered).
--      * an ANSWERED callback (connect_dt non-null, disposition in resolved /
--        transferred) IS in calls_answered, avg_speed_of_answer_seconds and the
--        resolution rates, with dialer pacing + ring inside speed_of_answer.
--      * calls_answered is therefore not calls_inbound - calls_abandoned: it
--        counts connected inbound calls AND connected outbound callbacks.
--
--    DECISION t_48812cac (2026-12-30, Chris option 2): the blended columns stay
--    exactly as published — no existing column value changes — and the inbound-
--    only ACD queue SLA is ADDED alongside them as `_inbound` columns, so a
--    consumer reads either population without a filter. The source contract of
--    record is verisim support/generator/docs/voice_model.md § Downstream contract.
--
--    INBOUND-ONLY POPULATION (direction = 'inbound' only): every `_inbound`
--    column is the SAME measure as its blended sibling, recomputed over the
--    inbound queue offers. The Contact Center Operations ACD tiles render both.
--
--      calls_answered_inbound                      connected inbound calls only —
--                                                  the denominator of both inbound
--                                                  resolution rates
--      abandonment_pct_inbound                     calls_abandoned / calls_inbound
--                                                  (outbound abandoned is always
--                                                  false, so calls_abandoned is the
--                                                  inbound abandoned count too)
--      avg_speed_of_answer_seconds_inbound         connected inbound calls
--      avg_speed_of_answer_offered_seconds_inbound every inbound offer, unconnected
--                                                  counted offered_dt -> end_dt
--      avg_queue_wait_seconds_inbound              source wait_seconds, inbound only
--      resolution_pct_inbound                      (resolved + follow_up_ticket) /
--                                                  calls_answered_inbound
--      strict_resolution_pct_inbound               resolved /
--                                                  calls_answered_inbound
--
--    NULL DISCIPLINE: the six rate and average columns above read NULL when
--    their own population is empty — no inbound offers in the row for
--    abandonment_pct_inbound, avg_speed_of_answer_offered_seconds_inbound and
--    avg_queue_wait_seconds_inbound; no connected inbound call for
--    avg_speed_of_answer_seconds_inbound, resolution_pct_inbound and
--    strict_resolution_pct_inbound. calls_answered_inbound is a COUNT, not a
--    rate: it has no denominator and reads 0 when the row has no connected
--    inbound call, including a (day, queue) row whose calls are all outbound.
--    `tests/assert_support_voice_inbound_sla_recomputes.sql` pins all seven
--    against the staging source, row by row.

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
        count(*) filter (where was_transferred or has_ticket) as calls_with_second_contact,

        -- Inbound-only ACD queue SLA — decision t_48812cac. The SAME measures as
        -- above, restricted to direction = 'inbound'; the blended columns keep
        -- their all-offered population untouched.
        count(*) filter (where was_connected and direction = 'inbound')
                                                             as calls_answered_inbound,
        round(100.0 * count(*) filter (where abandoned and direction = 'inbound')
              / nullif(count(*) filter (where direction = 'inbound'), 0), 2)
                                                             as abandonment_pct_inbound,
        round(avg(speed_of_answer_seconds)
              filter (where direction = 'inbound'
                        and speed_of_answer_seconds is not null)::numeric, 1)
                                                             as avg_speed_of_answer_seconds_inbound,
        round(avg(offered_to_contact_seconds)
              filter (where direction = 'inbound')::numeric, 1)
                                                             as avg_speed_of_answer_offered_seconds_inbound,
        round(avg(wait_seconds)
              filter (where direction = 'inbound')::numeric, 1)
                                                             as avg_queue_wait_seconds_inbound,
        round(100.0 * count(*) filter (where direction = 'inbound'
                                         and disposition in ('resolved',
                                                             'follow_up_ticket'))
              / nullif(count(*) filter (where was_connected
                                          and direction = 'inbound'), 0), 2)
                                                             as resolution_pct_inbound,
        round(100.0 * count(*) filter (where direction = 'inbound'
                                         and disposition = 'resolved')
              / nullif(count(*) filter (where was_connected
                                          and direction = 'inbound'), 0), 2)
                                                             as strict_resolution_pct_inbound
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
    -- Naive: a follow_up_ticket counts as handled on this call. Over the SAME
    -- denominator as the strict rate, so the gap between the two columns is exactly
    -- the follow-up rate — not an arithmetic artifact (see header note 3).
    round(100.0 * (d.calls_resolved + d.calls_follow_up_ticket)
          / nullif(d.calls_answered, 0), 2)                 as resolution_pct,
    -- Strict: only the source's 'resolved' disposition. A raised ticket is a
    -- customer contacting the business again, so it is not a resolution.
    round(100.0 * d.calls_resolved
          / nullif(d.calls_answered, 0), 2)                 as strict_resolution_pct,
    -- Inbound-only ACD queue SLA — additive, decision t_48812cac. The blended
    -- columns above are unchanged; these restrict the SAME measures to
    -- direction = 'inbound'. The six rate and average columns are NULL when
    -- their own denominator is empty; calls_answered_inbound is a count, has
    -- no denominator, and reads 0 when the row has no connected inbound call.
    d.calls_answered_inbound,
    d.abandonment_pct_inbound,
    d.avg_speed_of_answer_seconds_inbound,
    d.avg_speed_of_answer_offered_seconds_inbound,
    d.avg_queue_wait_seconds_inbound,
    d.resolution_pct_inbound,
    d.strict_resolution_pct_inbound
from daily d
order by d.offered_date desc, d.calls_offered desc