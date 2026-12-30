-- Ticket service level and first-contact resolution, one row per (day, queue).
--
-- GRAIN: one row per (ticket_date, queue_id). Every measure is a ratio or a
-- percentile over the day's tickets in that queue, never a raw event count — so
-- the row is the unit a contact-centre manager actually reviews, and two days are
-- comparable without re-deriving anything.
--
-- WHAT IS MEASURED, AND WHY EACH ONE IS DEFENSIBLE
--
-- * response SLA is measured against the QUEUE'S OWN sla_hours (support.queues),
--   not a constant. A 24h billing SLA and a 4h escalations SLA are different
--   promises, and holding both to 8 hours would report the compliant queue as
--   breaching. `sla_hours` and `avg_resolve_hours` come from the queue's own row,
--   so the breach rate and the resolution comparison both follow the contract the
--   source states.
--
-- * A ticket that is still open is NOT counted as meeting its SLA. This is the
--   single most common way a ticket SLA report flatters itself, and the source
--   makes it tempting: the generator auto-closes resolved tickets two days later
--   (`_advance_lifecycle` in support/generator/models/tickets.py), so a ticket
--   that was resolved in 3h but closed in 51h would breach a resolve-time SLA
--   if close_dt were used, and would look compliant if resolved_dt were used
--   without comment. Both stamps are reported (resolve_hours and close_hours)
--   and the SLA is stated against RESOLVE time, because that is what
--   `avg_resolve_hours` on the queue is describing too. The closure backlog is
--   published as `avg_closure_lag_seconds`: the mean per-ticket lag
--   (close_seconds - resolve_seconds) over tickets carrying BOTH stamps. It is
--   deliberately NOT `avg_close_seconds - avg_resolve_seconds`: those two means
--   have different denominators (a closed ticket is one whose 48h auto-close has
--   already happened, so on a recent day the closed subset is the fast-resolved
--   tickets only), and subtracting them produced a negative "backlog" on
--   prod/109 2026-12-27 (-6,673 s billing) while every closed ticket's own lag
--   was exactly +172,800 s. The paired mean is that invariant, averaged — so
--   the min_value: 0 test on it asserts a real property rather than an artefact.
--
-- * An open ticket contributes to `open_tickets` and to the BACKLOG, and is
--   excluded from every "of tickets that were answered" denominator rather than
--   silently counted as a success. `tickets_unanswered` is carried separately so
--   its share of the day's volume is legible: it is `not has_first_response`,
--   i.e. tickets with first_response_dt NULL — a ticket no agent ever replied
--   to. That population is real since verisim t_529c17bb (the lifecycle no
--   longer backfills first_response_dt on every touch), and it includes both
--   the still-open awaiting rows and resolved-without-response (silent close)
--   rows. The response-time percentiles (`avg`/`p50`/`p90_first_response_seconds`)
--   are over ANSWERED tickets only; an unanswered ticket has no response time
--   and is NULL, never 0.
--
-- * Whether a resolved ticket was ever ANSWERED does not change its SLA
--   measurement here: `resolve_vs_sla_ratio` is over resolved_seconds, so a
--   resolved-without-response ticket counts in `tickets_within_sla` /
--   `tickets_breached_sla`, and `tickets_resolved` is the denominator of both
--   `sla_compliance_pct` and `sla_breach_pct` (measured 300 of 13,268
--   resolved-without-response rows on the 1.3.21 source, ~2.3%). This is the
--   BLENDED definition, stated here rather than left to be rediscovered: the
--   resolve promise is about how long resolution took, and a self-served /
--   duplicate / silent close that resolves inside the queue's sla_hours met
--   it. Excluding that population would need its own column and redefine every
--   published percentage; it is deliberately not excluded.
--
-- * FCR comes from int_support_interactions, which owns the definition (stated
--   there, once). It is NOT recomputed here: two implementations of "first
--   contact resolution" in one project is how a dashboard and a mart end up
--   disagreeing with no way to tell which is right. A resolved-without-response
--   ticket reads TRUE under it unless it was reopened or handed off (an
--   escalated/reassigned action): measured on test/107 2026-12-30, of the 263
--   unanswered tickets 13 carried such an action and 1 was reopened, so 14 read
--   FALSE and 249 read TRUE. Under that qualifier it follows the same blended
--   convention as the SLA denominator above.
--
-- * `reopened_tickets` uses reopen_count > 0 AND cross-checks the audit trail.
--   The two disagree sometimes — the generator increments reopen_count and
--   writes a 'reopened' action together (`maybe_reopen_tickets`), so a
--   disagreement is a source condition, not a modelling choice.
--   `reopen_count_mismatch` counts it rather than picking a winner.

with tickets as (
    select
        t.created_date                                        as ticket_date,
        t.queue_id,
        t.queue_code,
        t.ticket_id,
        t.first_response_seconds,
        t.resolve_seconds,
        t.close_seconds,
        t.is_resolved,
        t.has_first_response,
        t.was_reopened,
        t.reopen_count,
        t.touch_count,
        q.sla_hours,
        q.avg_resolve_hours
    from {{ ref('stg_support_tickets') }} t
    join {{ ref('stg_support_queues') }} q on q.queue_id = t.queue_id
),

-- Reopen evidence from the audit trail, so the cross-check is against an
-- independent record rather than against the same column twice.
reopen_actions as (
    select
        ticket_id,
        count(*) filter (where is_reopen) as reopen_action_count
    from {{ ref('stg_support_ticket_actions') }}
    group by 1
),

-- The source's OWN breach opinions, so this mart can compare the source's view of
-- an SLA breach against the ratio it computes rather than assuming the ratio is
-- the only truth. Both CTEs read the same actions table and are deliberately kept
-- separate: merging them would recompute one grouped pass into two, which is free
-- at this size and confusing to read.
--
-- CTE ORDER IS LOAD-BEARING: a WITH item can only reference items DEFINED ABOVE
-- it. `breach_actions` therefore has to precede `tickets_enriched`, which joins
-- it — defining it after is a forward reference and Postgres rejects it with
-- "there is a WITH item named breach_actions, but it cannot be referenced from
-- this part of the query".
breach_actions as (
    select
        ticket_id,
        count(*) filter (where is_sla_breach) as sla_breach_count
    from {{ ref('stg_support_ticket_actions') }}
    group by 1
),

tickets_enriched as (
    select
        t.*,
        coalesce(ra.reopen_action_count, 0)         as reopen_action_count,
        coalesce(ba.sla_breach_count, 0)            as sla_breach_count,
        case when t.sla_hours > 0
             then t.resolve_seconds / (t.sla_hours * 3600.0)
        end                                         as resolve_vs_sla_ratio
    from tickets t
    left join reopen_actions ra on ra.ticket_id = t.ticket_id
    left join breach_actions ba on ba.ticket_id = t.ticket_id
),

fcr as (
    -- FCR for TICKET interactions only, from the definition that owns it.
    select
        i.interaction_date as ticket_date,
        i.queue_id,
        count(*)                                             as fcr_interactions,
        count(*) filter (where i.is_first_contact_resolution) as fcr_resolved_first_contact
    from {{ ref('int_support_interactions') }} i
    where i.interaction_type = 'ticket'
    group by 1, 2
),

daily as (
    select
        e.ticket_date,
        e.queue_id,
        any_value(e.queue_code)                             as queue_code,
        count(*)                                            as tickets_created,

        -- Response
        count(*) filter (where e.has_first_response)        as tickets_answered,
        count(*) filter (where not e.has_first_response)    as tickets_unanswered,
        round(avg(e.first_response_seconds)
              filter (where e.first_response_seconds is not null)::numeric, 1)
                                                            as avg_first_response_seconds,
        round(percentile_cont(0.5) within group (
              order by e.first_response_seconds)
              filter (where e.first_response_seconds is not null)::numeric, 1)
                                                            as p50_first_response_seconds,
        round(percentile_cont(0.90) within group (
              order by e.first_response_seconds)
              filter (where e.first_response_seconds is not null)::numeric, 1)
                                                            as p90_first_response_seconds,

        -- Resolution, against the queue's OWN sla_hours
        count(*) filter (where e.is_resolved)               as tickets_resolved,
        count(*) filter (where not e.is_resolved)           as tickets_open,
        count(*) filter (where e.is_resolved
                        and e.resolve_vs_sla_ratio is not null
                        and e.resolve_vs_sla_ratio <= 1)   as tickets_within_sla,
        count(*) filter (where e.is_resolved
                        and e.resolve_vs_sla_ratio is not null
                        and e.resolve_vs_sla_ratio > 1)    as tickets_breached_sla,
        round(avg(e.resolve_seconds)
              filter (where e.resolve_seconds is not null)::numeric, 1)
                                                            as avg_resolve_seconds,
        round(percentile_cont(0.90) within group (
              order by e.resolve_seconds)
              filter (where e.resolve_seconds is not null)::numeric, 1)
                                                            as p90_resolve_seconds,
        round(avg(e.close_seconds)
              filter (where e.close_seconds is not null)::numeric, 1)
                                                            as avg_close_seconds,
        -- Closure lag is a PAIRED measure: only tickets carrying BOTH stamps
        -- contribute, so this is the mean per-ticket (close - resolve) gap and
        -- not the difference of two differently-denominated means (which goes
        -- negative on a day whose closed subset is the fast-resolved tickets).
        round(avg(e.close_seconds - e.resolve_seconds)
              filter (where e.close_seconds is not null
                        and e.resolve_seconds is not null)::numeric, 1)
                                                            as avg_closure_lag_seconds,

        -- Rework
        count(*) filter (where e.was_reopened)              as reopened_tickets,
        count(*) filter (where e.reopen_count > 0
                        and e.reopen_action_count = 0)      as reopen_count_mismatch,
        count(*) filter (where e.reopen_action_count > 0
                        and e.reopen_count = 0)            as reopen_action_without_count,

        -- Effort
        sum(coalesce(e.touch_count, 0))                     as total_touch_count,
        round(avg(e.touch_count)::numeric, 2)               as avg_touch_count,

        -- SLA breach recorded by the source itself, which is a THIRD opinion
        -- alongside the ratio above and the queue's own avg_resolve_hours.
        sum(coalesce(e.sla_breach_count, 0))                as source_sla_breach_events,

        any_value(e.sla_hours)                              as queue_sla_hours,
        any_value(e.avg_resolve_hours)                      as queue_avg_resolve_hours
    from tickets_enriched e
    group by 1, 2
)

select
    d.ticket_date,
    d.queue_id,
    d.queue_code,
    d.queue_sla_hours,
    d.queue_avg_resolve_hours,
    d.tickets_created,
    d.tickets_answered,
    d.tickets_unanswered,
    d.tickets_resolved,
    d.tickets_open,
    d.tickets_within_sla,
    d.tickets_breached_sla,
    round(100.0 * d.tickets_within_sla
          / nullif(d.tickets_resolved, 0), 2)               as sla_compliance_pct,
    round(100.0 * d.tickets_breached_sla
          / nullif(d.tickets_resolved, 0), 2)               as sla_breach_pct,
    d.avg_first_response_seconds,
    d.p50_first_response_seconds,
    d.p90_first_response_seconds,
    d.avg_resolve_seconds,
    d.p90_resolve_seconds,
    d.avg_close_seconds,
    -- The closure backlog, over tickets that BOTH resolved and closed:
    -- resolve is when it was fixed, close is when the customer let it go.
    d.avg_closure_lag_seconds,
    d.reopened_tickets,
    round(100.0 * d.reopened_tickets
          / nullif(d.tickets_created, 0), 2)                as reopen_pct,
    d.reopen_count_mismatch,
    d.reopen_action_without_count,
    d.total_touch_count,
    d.avg_touch_count,
    d.source_sla_breach_events,
    f.fcr_interactions,
    f.fcr_resolved_first_contact,
    round(100.0 * f.fcr_resolved_first_contact
          / nullif(f.fcr_interactions, 0), 2)               as first_contact_resolution_pct
from daily d
left join fcr f
       on f.ticket_date = d.ticket_date
      and f.queue_id = d.queue_id
order by d.ticket_date desc, d.tickets_created desc