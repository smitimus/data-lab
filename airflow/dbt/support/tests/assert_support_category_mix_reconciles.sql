{{ config(tags=['post_marts']) }}
-- Tag: reads mart_support_category_mix AND staging, so it must run AFTER
-- run_marts. Both pre-mart test steps exclude the tag (t_d6241414).
--
-- mart_support_category_mix is recomputed INDEPENDENTLY here from
-- stg_support_tickets (+ the ticket_actions audit trail for the FCR handoff
-- evidence), stg_support_categories. It fails on:
--
--   * any category whose published measures disagree with the recomputation
--     (IS DISTINCT FROM, so a NULL-vs-number difference still fails);
--   * a category in staging tickets that has no mart row — an orphan category_id
--     that does not resolve against stg_support_categories lands here;
--   * a mart row with no categorized staging ticket;
--   * a dimension (category_name / category_queue_code / severity / is_active)
--     that differs from the category reference row;
--   * ticket_share_pct not summing to 100 (±0.05 for 2-dp rounding) when the
--     mart is non-empty;
--   * ticket_count total differing from the number of staging tickets that carry
--     a category (an uncategorised ticket — category_id NULL, nullable in the
--     source — is legitimately OUTSIDE the mix and is NOT a failure; this branch
--     only catches the mart losing a categorized ticket).
--
-- The FCR policy is mirrored from int_support_interactions: a ticket is
-- first-contact-resolved when its resolution_state is resolved (not cancelled,
-- resolved_dt present) AND it was not reopened (reopen_count = 0) and the audit
-- trail carries no handoff (no 'reassigned'/'escalated' action). The two
-- denominators are the ticket-sla conventions: fcr / ticket_count and reopened /
-- ticket_count.
--
-- Empty staging (no categorized tickets) must leave the mart empty: the third
-- branch fails on any mart row with no expected row, so a fabricated zero row is
-- reported.

with handoffs as (
    select
        ticket_id,
        count(*) filter (where is_handoff)      as handoff_count
    from {{ ref('stg_support_ticket_actions') }}
    group by 1
),

tickets as (
    select
        t.category_id,
        -- int_support_interactions' ticket resolution state, mirrored here so
        -- the recomputation does not read the intermediate it is checking.
        (t.status <> 'cancelled' and t.is_resolved) as is_resolved_int,
        t.has_first_response,
        t.first_response_seconds,
        t.resolve_seconds,
        coalesce(t.reopen_count, 0)                 as reopen_count,
        coalesce(h.handoff_count, 0)                as handoff_count
    from {{ ref('stg_support_tickets') }} t
    left join handoffs h on h.ticket_id = t.ticket_id
    where t.category_id is not null
),

expected_base as (
    select
        category_id,
        count(*)                                                as ticket_count,
        count(*) filter (where is_resolved_int)                 as tickets_resolved,
        count(*) filter (where not is_resolved_int)             as tickets_open,
        count(*) filter (where has_first_response)              as tickets_answered,
        count(*) filter (where not has_first_response)          as tickets_unanswered,
        count(*) filter (where is_resolved_int
                          and reopen_count = 0
                          and handoff_count = 0)                as tickets_first_contact_resolved,
        count(*) filter (where reopen_count > 0)                as reopened_tickets,
        round(avg(first_response_seconds)
              filter (where first_response_seconds is not null)::numeric, 1)
                                                                as avg_first_response_seconds,
        round(avg(resolve_seconds)
              filter (where resolve_seconds is not null)::numeric, 1)
                                                                as avg_resolve_seconds
    from tickets
    group by 1
),

expected as (
    select
        e.*,
        round(100.0 * e.ticket_count
              / nullif(sum(e.ticket_count) over (), 0), 2)      as ticket_share_pct,
        round(100.0 * e.tickets_first_contact_resolved
              / nullif(e.ticket_count, 0), 2)                   as first_contact_resolution_pct,
        round(100.0 * e.reopened_tickets
              / nullif(e.ticket_count, 0), 2)                   as reopen_pct
    from expected_base e
),

mart as (
    select
        m.category_id,
        m.category_name,
        m.category_queue_code,
        m.severity,
        m.is_active,
        m.ticket_count,
        m.ticket_share_pct,
        m.tickets_resolved,
        m.tickets_open,
        m.tickets_answered,
        m.tickets_unanswered,
        m.tickets_first_contact_resolved,
        m.first_contact_resolution_pct,
        m.reopened_tickets,
        m.reopen_pct,
        m.avg_first_response_seconds,
        m.avg_resolve_seconds
    from {{ ref('mart_support_category_mix') }} m
),

categories as (
    select
        category_id,
        category_name,
        queue_code            as category_queue_code,
        severity,
        is_active
    from {{ ref('stg_support_categories') }}
),

violations as (

    -- 1. a published measure or dimension disagrees with the recomputation
    select
        m.category_id,
        'category row disagrees with the staging recomputation' as violation
    from mart m
    left join expected e on e.category_id = m.category_id
    left join categories c on c.category_id = m.category_id
    where e.category_id is not null
      and (m.ticket_count                     is distinct from e.ticket_count
        or m.ticket_share_pct                 is distinct from e.ticket_share_pct
        or m.tickets_resolved                 is distinct from e.tickets_resolved
        or m.tickets_open                     is distinct from e.tickets_open
        or m.tickets_answered                 is distinct from e.tickets_answered
        or m.tickets_unanswered               is distinct from e.tickets_unanswered
        or m.tickets_first_contact_resolved   is distinct from e.tickets_first_contact_resolved
        or m.first_contact_resolution_pct     is distinct from e.first_contact_resolution_pct
        or m.reopened_tickets                 is distinct from e.reopened_tickets
        or m.reopen_pct                       is distinct from e.reopen_pct
        or m.avg_first_response_seconds       is distinct from e.avg_first_response_seconds
        or m.avg_resolve_seconds              is distinct from e.avg_resolve_seconds
        or m.category_name                    is distinct from c.category_name
        or m.category_queue_code              is distinct from c.category_queue_code
        or m.severity                         is distinct from c.severity
        or m.is_active                        is distinct from c.is_active)

    union all

    -- 2. a categorized staging ticket whose category has no mart row (also an
    --    orphan category_id: not in stg_support_categories)
    select
        e.category_id,
        'category in staging tickets has no mart row'
    from expected e
    left join mart m on m.category_id = e.category_id
    where m.category_id is null

    union all

    -- 3. a mart row with no categorized staging ticket (fabricated, or the
    --    degraded empty-staging case left rows behind)
    select
        m.category_id,
        'mart row has no categorized ticket in staging'
    from mart m
    left join expected e on e.category_id = m.category_id
    where e.category_id is null
)

select category_id, violation from violations

union all

-- 4. the mix shares must add to 100 when there is a mix at all
select
    null::uuid,
    'ticket_share_pct sums to ' || round(sum(ticket_share_pct), 2)::text
from {{ ref('mart_support_category_mix') }}
having count(*) > 0
   and (sum(ticket_share_pct) < 99.95 or sum(ticket_share_pct) > 100.05)

union all

-- 5. the mart's ticket total equals the staging categorized-ticket count
select
    null::uuid,
    'mart ticket_count total ' || coalesce((select sum(ticket_count) from {{ ref('mart_support_category_mix') }}), 0)::text
    || ' != staging categorized tickets '
    || (select count(*) from {{ ref('stg_support_tickets') }} where category_id is not null)::text
where coalesce((select sum(ticket_count) from {{ ref('mart_support_category_mix') }}), 0)
      <> (select count(*) from {{ ref('stg_support_tickets') }} where category_id is not null)
