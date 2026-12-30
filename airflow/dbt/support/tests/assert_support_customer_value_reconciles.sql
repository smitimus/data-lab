{{ config(tags=['post_marts']) }}
-- Tag: reads mart_support_customer_value AND staging, so it must run AFTER
-- run_marts. Both pre-mart test steps exclude the tag (t_d6241414).
--
-- mart_support_customer_value is recomputed INDEPENDENTLY here from
-- stg_support_customers and the three contact staging models (+ the ticket_actions
-- audit trail for the ticket FCR handoff evidence). It fails on:
--
--   * a tier whose published measures disagree with the recomputation
--     (IS DISTINCT FROM, so a NULL-vs-number difference still fails);
--   * a staged customer tier with no mart row, and a mart tier with no staged
--     customer;
--   * customer_count not summing to stg_support_customers;
--   * contacts not summing to the ATTRIBUTED staging contacts — the identity
--     that names the exclusion: a voice call with customer_id NULL cannot be
--     assigned to any tier and is left out of `contacts` (tickets and chat carry
--     a customer on every row). `attributed + unattributed = all staging
--     interactions` is asserted too, so the exclusion can never silently grow;
--   * customer_share_pct or contacts_share_pct not summing to 100 (±0.05).
--
-- The resolution / FCR policies are mirrored from int_support_interactions:
--   ticket resolved  = status <> 'cancelled' and resolved_dt is not null
--   ticket FCR       = resolved AND reopen_count = 0 AND no handoff action
--   voice  resolved  = not abandoned;  FCR = disposition = 'resolved'
--   chat   resolved  = status = 'completed'; FCR = completed AND not
--                      transferred_to_ticket
-- Both denominators are EVERY attributed contact of the tier (resolution_pct =
-- resolved / contacts; first_contact_resolution_pct = fcr / contacts), matching
-- mart_support_ticket_sla.
--
-- Empty staging leaves the mart empty: branch 3 fails on any mart row with no
-- staged customer.

with ticket_handoffs as (
    select
        ticket_id,
        count(*) filter (where is_handoff)      as handoff_count
    from {{ ref('stg_support_ticket_actions') }}
    group by 1
),

tickets as (
    select
        t.customer_id,
        'ticket'                                as interaction_type,
        (t.status <> 'cancelled' and t.is_resolved) as is_resolved,
        (t.status <> 'cancelled' and t.is_resolved
         and coalesce(t.reopen_count, 0) = 0
         and coalesce(h.handoff_count, 0) = 0)  as is_fcr
    from {{ ref('stg_support_tickets') }} t
    left join ticket_handoffs h on h.ticket_id = t.ticket_id
    where t.customer_id is not null
),

calls as (
    select
        c.customer_id,
        'voice'                                 as interaction_type,
        (not c.abandoned)                       as is_resolved,
        (c.disposition = 'resolved')            as is_fcr
    from {{ ref('stg_support_voice_calls') }} c
    where c.customer_id is not null
),

chats as (
    select
        s.customer_id,
        'chat'                                  as interaction_type,
        (s.status = 'completed')                as is_resolved,
        (s.status = 'completed'
         and not s.transferred_to_ticket)       as is_fcr
    from {{ ref('stg_support_chat_sessions') }} s
    where s.customer_id is not null
),

attributed_contacts as (
    select * from tickets
    union all
    select * from calls
    union all
    select * from chats
),

per_customer as (
    select
        customer_id,
        count(*)                                                as contacts,
        count(*) filter (where interaction_type = 'ticket')     as tickets,
        count(*) filter (where interaction_type = 'voice')      as voice_contacts,
        count(*) filter (where interaction_type = 'chat')       as chat_contacts,
        count(*) filter (where is_resolved)                     as contacts_resolved,
        count(*) filter (where is_fcr)                          as contacts_first_contact_resolved
    from attributed_contacts
    group by 1
),

banded as (
    select
        c.tier,
        c.customer_id,
        c.lifetime_value,
        (p.customer_id is not null)             as has_contact,
        coalesce(p.contacts, 0)                 as contacts,
        coalesce(p.tickets, 0)                  as tickets,
        coalesce(p.voice_contacts, 0)           as voice_contacts,
        coalesce(p.chat_contacts, 0)            as chat_contacts,
        coalesce(p.contacts_resolved, 0)        as contacts_resolved,
        coalesce(p.contacts_first_contact_resolved, 0)
                                                as contacts_first_contact_resolved
    from {{ ref('stg_support_customers') }} c
    left join per_customer p on p.customer_id = c.customer_id
),

expected_base as (
    select
        tier,
        count(*)                                        as customer_count,
        round(avg(lifetime_value)::numeric, 2)          as avg_lifetime_value,
        round(sum(lifetime_value)::numeric, 2)          as total_lifetime_value,
        count(*) filter (where has_contact)             as customers_with_contact,
        sum(contacts)                                   as contacts,
        sum(tickets)                                    as tickets,
        sum(voice_contacts)                             as voice_contacts,
        sum(chat_contacts)                              as chat_contacts,
        sum(contacts_resolved)                          as contacts_resolved,
        sum(contacts_first_contact_resolved)            as contacts_first_contact_resolved,
        count(*) filter (where contacts >= 2)           as repeat_customers
    from banded
    group by 1
),

expected as (
    select
        e.*,
        round(100.0 * e.customer_count
              / nullif(sum(e.customer_count) over (), 0), 2) as customer_share_pct,
        round(100.0 * e.customers_with_contact
              / nullif(e.customer_count, 0), 2)               as contact_rate_pct,
        round(100.0 * e.contacts
              / nullif(sum(e.contacts) over (), 0), 2)        as contacts_share_pct,
        round(e.contacts::numeric
              / nullif(e.customers_with_contact, 0), 2)       as contacts_per_contacted_customer,
        round(100.0 * e.repeat_customers
              / nullif(e.customers_with_contact, 0), 2)       as repeat_contact_pct,
        round(100.0 * e.contacts_resolved
              / nullif(e.contacts, 0), 2)                     as resolution_pct,
        round(100.0 * e.contacts_first_contact_resolved
              / nullif(e.contacts, 0), 2)                     as first_contact_resolution_pct
    from expected_base e
),

mart as (
    select
        v.tier,
        v.customer_count,
        v.customer_share_pct,
        v.avg_lifetime_value,
        v.total_lifetime_value,
        v.customers_with_contact,
        v.contact_rate_pct,
        v.contacts,
        v.contacts_share_pct,
        v.contacts_per_contacted_customer,
        v.repeat_customers,
        v.repeat_contact_pct,
        v.tickets,
        v.voice_contacts,
        v.chat_contacts,
        v.contacts_resolved,
        v.resolution_pct,
        v.contacts_first_contact_resolved,
        v.first_contact_resolution_pct
    from {{ ref('mart_support_customer_value') }} v
),

violations as (

    -- 1. a tier's published measures disagree with the recomputation
    select
        m.tier,
        'tier row disagrees with the staging recomputation' as violation
    from mart m
    join expected e on e.tier = m.tier
    where m.customer_count                      is distinct from e.customer_count
       or m.customer_share_pct                  is distinct from e.customer_share_pct
       or m.avg_lifetime_value                  is distinct from e.avg_lifetime_value
       or m.total_lifetime_value                is distinct from e.total_lifetime_value
       or m.customers_with_contact              is distinct from e.customers_with_contact
       or m.contact_rate_pct                    is distinct from e.contact_rate_pct
       or m.contacts                            is distinct from e.contacts
       or m.contacts_share_pct                  is distinct from e.contacts_share_pct
       or m.contacts_per_contacted_customer     is distinct from e.contacts_per_contacted_customer
       or m.repeat_customers                    is distinct from e.repeat_customers
       or m.repeat_contact_pct                  is distinct from e.repeat_contact_pct
       or m.tickets                             is distinct from e.tickets
       or m.voice_contacts                      is distinct from e.voice_contacts
       or m.chat_contacts                       is distinct from e.chat_contacts
       or m.contacts_resolved                   is distinct from e.contacts_resolved
       or m.resolution_pct                      is distinct from e.resolution_pct
       or m.contacts_first_contact_resolved     is distinct from e.contacts_first_contact_resolved
       or m.first_contact_resolution_pct        is distinct from e.first_contact_resolution_pct

    union all

    -- 2. a staged customer tier with no mart row
    select
        e.tier,
        'customer tier in staging has no mart row'
    from expected e
    left join mart m on m.tier = e.tier
    where m.tier is null

    union all

    -- 3. a mart tier with no staged customer (fabricated, or a non-empty mart
    --    over an empty staging table)
    select
        m.tier,
        'mart tier has no staged customer'
    from mart m
    left join expected e on e.tier = m.tier
    where e.tier is null
)

select tier, violation from violations

union all

-- 4. per-tier customer counts sum to the staged customer base
select
    null::varchar(20),
    'customer_count sums to ' || coalesce((select sum(customer_count) from {{ ref('mart_support_customer_value') }}), 0)::text
    || ' vs staged customers ' || (select count(*) from {{ ref('stg_support_customers') }})::text
where coalesce((select sum(customer_count) from {{ ref('mart_support_customer_value') }}), 0)
      <> (select count(*) from {{ ref('stg_support_customers') }})

union all

-- 5. attributed contacts sum to the mart's contacts — and the unattributed
--    voice population (customer_id NULL) closes the identity to every staging
--    interaction, so the exclusion cannot silently grow
select
    null::varchar(20),
    'contacts sum to ' || coalesce((select sum(contacts) from {{ ref('mart_support_customer_value') }}), 0)::text
    || ' vs attributed staging contacts '
    || (select count(*) from attributed_contacts)::text
where coalesce((select sum(contacts) from {{ ref('mart_support_customer_value') }}), 0)
      <> (select count(*) from attributed_contacts)

union all

select
    null::varchar(20),
    'attributed ' || (select count(*) from attributed_contacts)::text
    || ' + unattributed voice '
    || (select count(*) from {{ ref('stg_support_voice_calls') }} where customer_id is null)::text
    || ' != all staging contacts '
    || ((select count(*) from {{ ref('stg_support_tickets') }})
        + (select count(*) from {{ ref('stg_support_voice_calls') }})
        + (select count(*) from {{ ref('stg_support_chat_sessions') }}))::text
where (select count(*) from attributed_contacts)
      + (select count(*) from {{ ref('stg_support_voice_calls') }} where customer_id is null)
      <> (select count(*) from {{ ref('stg_support_tickets') }})
         + (select count(*) from {{ ref('stg_support_voice_calls') }})
         + (select count(*) from {{ ref('stg_support_chat_sessions') }})

union all

-- 6. the two share columns must add to 100 when the mart is non-empty
select
    null::varchar(20),
    'customer_share_pct sums to ' || round(sum(customer_share_pct), 2)::text
from {{ ref('mart_support_customer_value') }}
having count(*) > 0
   and (sum(customer_share_pct) < 99.95 or sum(customer_share_pct) > 100.05)

union all

select
    null::varchar(20),
    'contacts_share_pct sums to ' || round(sum(contacts_share_pct), 2)::text
from {{ ref('mart_support_customer_value') }}
having count(*) > 0
   and (sum(contacts_share_pct) < 99.95 or sum(contacts_share_pct) > 100.05)
