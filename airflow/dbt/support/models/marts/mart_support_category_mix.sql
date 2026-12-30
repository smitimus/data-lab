-- Ticket category mix (t_474c3b27).
--
-- GRAIN: one row per ticket `category_id` that has at least one ticket.
--
-- WHY THIS MART EXISTS. raw_support.categories is ingested and staged
-- (stg_support_categories) and nothing consumed it, so the reference list
-- reached no visual (reach map gap t_474c3b27, decision desk option 1: chart the
-- category mix on Contact Center Operations). The ticket category is carried
-- into int_support_interactions (category_id), which is where this mart reads the
-- fact from — so the ticket population here is the same one every other support
-- mart counts, and "how many tickets" agrees across them.
--
-- A CATEGORY CUT IS A TICKET CUT. Only tickets carry a category_id: voice calls
-- and chat sessions keep a typed NULL (the source has no category on those
-- channels), which is why this mart filters interaction_type = 'ticket' rather
-- than slicing a channel-blended population.
--
-- `severity` is a property of the CATEGORY — what KIND of problem it is (low /
-- normal / high / critical) — and is deliberately NOT the ticket's `priority`,
-- which is how urgent THIS ticket was. Reporting one as the other would rank a
-- routine invoice question and a critical outage on the same axis.
--
-- category_queue_code IS THE CATEGORY'S HOME QUEUE, NOT THE TICKET'S QUEUE.
-- Measured on test/107 2026-12-30: 1,281 of 13,480 tickets carry a category
-- whose home queue differs from the queue the ticket is actually in (a billing
-- category escalated to `escalations`, mostly). The mart therefore joins the
-- ticket fact to the category on `category_id` only and publishes the category's
-- home queue as a dimension of the CATEGORY; the ticket's routed queue and its
-- SLA belong to mart_support_ticket_sla (one row per day x queue), and nothing
-- here re-attributes a ticket to its category's home queue.
--
-- WHAT A "MIX" IS. `ticket_share_pct` is the category's share of every
-- categorized ticket in the ingested history (tickets / all categorized tickets,
-- 2 dp). Rounding can make the column sum to 99.99 / 100.01 across the 30
-- categories; the reconciliation test tolerates 0.05.
--
-- UNCATEGORISED TICKETS ARE OUTSIDE THE MIX, NOT ZEROED INTO ONE. The source
-- column support.tickets.category_id is NULLABLE, so the INNER JOIN from the
-- ticket fact to the reference list drops a ticket that carries no category
-- rather than inventing an "unknown" bucket. Measured on test/107 2026-12-30: 0
-- of 13,480 tickets carry a NULL category_id. The reconciliation test holds the
-- identity `sum(ticket_count) = staging tickets with a non-null category_id`, so
-- a NULL population shows up as a named failure instead of a silently smaller
-- denominator. The same holds for a category_id that does not resolve against
-- stg_support_categories: the INNER JOIN drops it and the test names it.
--
-- FIRST CONTACT RESOLUTION COMES FROM int_support_interactions, which owns the
-- definition (stated there, once). It is NOT recomputed here. The denominator is
-- EVERY ticket of the category — `fcr / tickets_created` — matching
-- mart_support_ticket_sla.first_contact_resolution_pct, so the two FCR numbers on
-- the same dashboard are the same convention: an open ticket is in the
-- denominator and not in the numerator. `reopen_pct` likewise mirrors
-- mart_support_ticket_sla (reopened / tickets_created).
--
-- Response and resolve times are means over their own non-NULL populations:
-- `avg_first_response_seconds` over ANSWERED tickets only (an unanswered ticket
-- has no response time — NULL, never 0) and `avg_resolve_seconds` over RESOLVED
-- tickets only (int_support_interactions projects a ticket's resolve cycle as
-- handle_seconds; NULL while open). A category whose tickets are all open on a
-- slot would carry a NULL mean, which is honest; it is not coalesced to 0.
--
-- DEGRADES TO AN EMPTY SET on a slot with no tickets staged: the grouping runs
-- over the ticket fact, so a group by over zero rows gives zero rows rather than
-- fabricating 30 categories of zeroes and a 0/0 mix. No wall clock is read, so a
-- fixed data dir re-derives identically.
--
-- Charted on Contact Center Operations ("Ticket Mix by Category" — a `table`
-- tile: the dataset is a dateless per-category snapshot).

{{ config(materialized='table') }}

with tickets as (
    select
        i.category_id,
        i.is_resolved,
        i.was_answered,
        i.is_first_contact_resolution,
        coalesce(i.reopen_count, 0)             as reopen_count,
        i.response_seconds,
        i.handle_seconds
    from {{ ref('int_support_interactions') }} i
    where i.interaction_type = 'ticket'
      and i.category_id is not null
),

per_category as (
    select
        t.category_id,
        count(*)                                            as ticket_count,
        count(*) filter (where t.is_resolved)               as tickets_resolved,
        count(*) filter (where not t.is_resolved)           as tickets_open,
        count(*) filter (where t.was_answered)              as tickets_answered,
        count(*) filter (where not t.was_answered)          as tickets_unanswered,
        count(*) filter (where t.is_first_contact_resolution)
                                                            as tickets_first_contact_resolved,
        count(*) filter (where t.reopen_count > 0)          as reopened_tickets,
        round(avg(t.response_seconds)
              filter (where t.response_seconds is not null)::numeric, 1)
                                                            as avg_first_response_seconds,
        round(avg(t.handle_seconds)
              filter (where t.handle_seconds is not null)::numeric, 1)
                                                            as avg_resolve_seconds
    from tickets t
    group by 1
),

totals as (
    select sum(ticket_count) as tickets_all
    from per_category
)

select
    c.category_id,
    c.category_name,
    c.queue_code                                            as category_queue_code,
    c.severity,
    c.is_active,
    p.ticket_count,
    round(100.0 * p.ticket_count
          / nullif(tot.tickets_all, 0), 2)                  as ticket_share_pct,
    p.tickets_resolved,
    p.tickets_open,
    p.tickets_answered,
    p.tickets_unanswered,
    p.tickets_first_contact_resolved,
    round(100.0 * p.tickets_first_contact_resolved
          / nullif(p.ticket_count, 0), 2)                   as first_contact_resolution_pct,
    p.reopened_tickets,
    round(100.0 * p.reopened_tickets
          / nullif(p.ticket_count, 0), 2)                   as reopen_pct,
    p.avg_first_response_seconds,
    p.avg_resolve_seconds
from per_category p
join {{ ref('stg_support_categories') }} c
  on c.category_id = p.category_id
cross join totals tot
order by c.category_name
