{{ config(tags=['post_marts']) }}
-- Tag: reads mart_support_voice_service_level AND stg_support_voice_calls, so it
-- must run AFTER run_marts. Both pre-mart test steps exclude the tag
-- (t_d6241414).
--
-- The inbound-only ACD queue SLA columns (decision t_48812cac) are the SAME
-- aggregates as their blended siblings, restricted to direction = 'inbound'.
-- This test recomputes all seven from the staging source and fails on any
-- (day, queue) where a mart column disagrees with that recomputation — the
-- invariant that makes the additive columns trustworthy without every consumer
-- applying the filter itself:
--
--   calls_answered_inbound                        count of connected inbound calls
--   abandonment_pct_inbound                       round(100 * abandoned_inbound / inbound, 2)
--   avg_speed_of_answer_seconds_inbound           round(avg(speed_of_answer) over connected
--                                                        inbound, 1)
--   avg_speed_of_answer_offered_seconds_inbound   round(avg(offered->end | offered->connect)
--                                                        over inbound, 1)
--   avg_queue_wait_seconds_inbound                round(avg(wait_seconds) over inbound, 1)
--   resolution_pct_inbound                        round(100 * (resolved + follow_up_ticket)
--                                                        / calls_answered_inbound, 2)
--   strict_resolution_pct_inbound                 round(100 * resolved / calls_answered_inbound, 2)
--
-- NULL discipline: a rate or average is NULL when its own denominator is empty
-- (no inbound offer in the row, or no connected inbound call).
-- calls_answered_inbound is a COUNT, not a rate: it has no denominator and reads
-- 0 when the row has no connected inbound call, including a (day, queue) row
-- whose calls are all outbound. The comparison uses IS DISTINCT FROM so a
-- NULL-vs-number disagreement still fails. `expected` covers EVERY (day, queue)
-- group in staging — the direction = 'inbound' restriction sits inside the
-- aggregates, exactly as in the mart — so an all-outbound group is compared as
-- 0 on calls_answered_inbound and NULL on the other six rather than being
-- absent from expected; a (day, queue) group with no mart row is reported too.
--
-- The blended columns (abandonment_pct, avg_speed_of_answer_seconds, ...) are a
-- published contract of their own and are deliberately NOT recomputed here:
-- they span two populations — every offered row for abandonment_pct and the
-- offered-population measures, connected calls only for
-- avg_speed_of_answer_seconds and the two resolution rates (see the mart's
-- header § 4).

with source as (
    select
        offered_date,
        queue_id,
        direction,
        was_connected,
        abandoned,
        disposition,
        wait_seconds,
        speed_of_answer_seconds,
        case
            when connect_dt is null then extract(epoch from (end_dt - offered_dt))
            else extract(epoch from (connect_dt - offered_dt))
        end as offered_to_contact_seconds
    from {{ ref('stg_support_voice_calls') }}
),

expected as (
    select
        offered_date,
        queue_id,
        count(*) filter (where direction = 'inbound')                  as calls_inbound,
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
              filter (where direction = 'inbound')::numeric, 1)        as avg_speed_of_answer_offered_seconds_inbound,
        round(avg(wait_seconds)
              filter (where direction = 'inbound')::numeric, 1)        as avg_queue_wait_seconds_inbound,
        round(100.0 * count(*) filter (where direction = 'inbound'
                                         and disposition in ('resolved', 'follow_up_ticket'))
              / nullif(count(*) filter (where was_connected
                                          and direction = 'inbound'), 0), 2)
                                                                        as resolution_pct_inbound,
        round(100.0 * count(*) filter (where direction = 'inbound'
                                         and disposition = 'resolved')
              / nullif(count(*) filter (where was_connected
                                          and direction = 'inbound'), 0), 2)
                                                                        as strict_resolution_pct_inbound
    from source
    group by 1, 2
),

mart as (
    select
        offered_date,
        queue_id,
        calls_answered_inbound,
        abandonment_pct_inbound,
        avg_speed_of_answer_seconds_inbound,
        avg_speed_of_answer_offered_seconds_inbound,
        avg_queue_wait_seconds_inbound,
        resolution_pct_inbound,
        strict_resolution_pct_inbound
    from {{ ref('mart_support_voice_service_level') }}
)

select
    m.offered_date,
    m.queue_id,
    m.calls_answered_inbound          as mart_calls_answered_inbound,
    e.calls_answered_inbound          as expected_calls_answered_inbound,
    m.abandonment_pct_inbound         as mart_abandonment_pct_inbound,
    e.abandonment_pct_inbound         as expected_abandonment_pct_inbound,
    m.avg_speed_of_answer_seconds_inbound             as mart_asa_connected_inbound,
    e.avg_speed_of_answer_seconds_inbound             as expected_asa_connected_inbound,
    m.avg_speed_of_answer_offered_seconds_inbound     as mart_asa_offered_inbound,
    e.avg_speed_of_answer_offered_seconds_inbound     as expected_asa_offered_inbound,
    m.avg_queue_wait_seconds_inbound                  as mart_queue_wait_inbound,
    e.avg_queue_wait_seconds_inbound                  as expected_queue_wait_inbound,
    m.resolution_pct_inbound          as mart_resolution_pct_inbound,
    e.resolution_pct_inbound          as expected_resolution_pct_inbound,
    m.strict_resolution_pct_inbound   as mart_strict_resolution_pct_inbound,
    e.strict_resolution_pct_inbound   as expected_strict_resolution_pct_inbound,
    'mart row disagrees with the inbound recomputation'                    as violation
from mart m
left join expected e
  on m.offered_date = e.offered_date
 and m.queue_id = e.queue_id
where m.calls_answered_inbound is distinct from e.calls_answered_inbound
   or m.abandonment_pct_inbound is distinct from e.abandonment_pct_inbound
   or m.avg_speed_of_answer_seconds_inbound is distinct from e.avg_speed_of_answer_seconds_inbound
   or m.avg_speed_of_answer_offered_seconds_inbound is distinct from e.avg_speed_of_answer_offered_seconds_inbound
   or m.avg_queue_wait_seconds_inbound is distinct from e.avg_queue_wait_seconds_inbound
   or m.resolution_pct_inbound is distinct from e.resolution_pct_inbound
   or m.strict_resolution_pct_inbound is distinct from e.strict_resolution_pct_inbound

union all

select
    e.offered_date,
    e.queue_id,
    null::bigint,
    e.calls_answered_inbound,
    null::numeric,
    e.abandonment_pct_inbound,
    null::numeric,
    e.avg_speed_of_answer_seconds_inbound,
    null::numeric,
    e.avg_speed_of_answer_offered_seconds_inbound,
    null::numeric,
    e.avg_queue_wait_seconds_inbound,
    null::numeric,
    e.resolution_pct_inbound,
    null::numeric,
    e.strict_resolution_pct_inbound,
    '`(day, queue)` group has no mart row'
from expected e
left join mart m
  on m.offered_date = e.offered_date
 and m.queue_id = e.queue_id
where m.offered_date is null
