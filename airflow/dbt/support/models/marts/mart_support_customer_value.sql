-- Support contact profile by customer value band (t_474c3b27).
--
-- GRAIN: one row per customer `tier` (standard | plus | premium | vip).
--
-- WHY THIS MART EXISTS. raw_support.customers is ingested and staged
-- (stg_support_customers) and nothing consumed it, so the customer reference
-- list reached no visual (reach map gap t_474c3b27, decision desk option 1:
-- chart customer value bands on Contact Center Operations). It answers, per
-- value band: how much of the customer base is there, how many of them ever
-- contact support, how much contact load they generate, how many are REPEAT
-- contacts, and how their contacts resolve.
--
-- THE BAND IS THE SOURCE'S OWN `tier`, NOT AN INVENTED lifetime_value CUT.
-- `tier` is the source's customer-value segment (staging.yml: "A customer-value
-- segment"). lifetime_value overlaps across tiers on test/107 2026-12-30
-- (standard max 899.23 vs plus min 100.05; premium 401.42-6945.50; vip
-- 1082.09-24936.53), so thresholding lifetime_value would cut across the
-- source's own segmentation and produce bands nobody's CRM agrees with.
-- lifetime_value is published per band as an average and a total instead.
--
-- lifetime_value IS A SOURCE-MAINTAINED ATTRIBUTE AND IS NOT RECONCILED WITH
-- CONTACTS. It is the customer's total spend with the business, maintained by the
-- source; summing support activity and calling the two a reconciliation would be
-- wrong — the two measure different things (staging.yml says so too).
--
-- ATTRIBUTED CONTACTS ONLY. A contact enters a band through
-- int_support_interactions.customer_id. Voice calls can arrive without a
-- customer (customer_id is NULL on a share of inbound calls — measured on
-- test/107 2026-12-30: 6,562 of 27,254 voice rows have no customer_id), and such
-- a contact cannot be assigned to ANY tier. It is therefore excluded from
-- `contacts` rather than forced into a bucket or silently redistributed; the
-- reconciliation test holds the identity
-- `sum(mart.contacts) = int rows with a non-null customer_id` and names the
-- unattributed count. Tickets and chat carry a customer on every row (0 NULL).
-- A customer id that does not resolve against stg_support_customers is likewise
-- dropped by the join from the band side and named by the test.
--
-- THE CUSTOMER BASE IS THE DENOMINATOR FOR CONTACT RATE. Every staged customer
-- is in exactly one tier row (`customer_count` sums to stg_support_customers),
-- including the customers who never contacted support — the ones who never
-- called are the point of `contact_rate_pct`
-- (customers_with_contact / customer_count). An INNER JOIN to contacts would
-- silently drop them and make the rate read 100%.
--
-- REPEAT CONTACT is a customer with 2 or more attributed contacts across all
-- three channels (ticket + voice + chat), over the customers who contacted at
-- least once (`repeat_contact_pct` = repeat_customers / customers_with_contact).
-- Counting it over the whole customer base instead would mix "never called" into
-- a rate about calling twice.
--
-- RESOLUTION come from int_support_interactions' own resolution_state and
-- first_contact_resolution definitions (stated there, once) and are NOT
-- recomputed here. Both denominators are EVERY attributed contact of the band,
-- matching mart_support_ticket_sla: `resolution_pct` = resolved / contacts, and
-- `first_contact_resolution_pct` = first-contact-resolved / contacts (an open or
-- abandoned contact is in the denominator and not in the numerator).
--
-- DEGRADES TO AN EMPTY SET when no customers are staged (group by over zero
-- rows). No wall clock is read, so a fixed data dir re-derives identically.
--
-- Charted on Contact Center Operations ("Support Contacts by Customer Value
-- Band", a `pie` tile, and "Customer Value Band Profile", a `table` tile — the
-- dataset is a dateless per-tier snapshot).

{{ config(materialized='table') }}

with customers as (
    select
        customer_id,
        tier,
        lifetime_value
    from {{ ref('stg_support_customers') }}
),

contacts as (
    select
        i.customer_id,
        i.interaction_type,
        i.is_resolved,
        i.is_first_contact_resolution
    from {{ ref('int_support_interactions') }} i
    where i.customer_id is not null
),

per_customer as (
    select
        customer_id,
        count(*)                                                            as contacts,
        count(*) filter (where interaction_type = 'ticket')                 as tickets,
        count(*) filter (where interaction_type = 'voice')                  as voice_contacts,
        count(*) filter (where interaction_type = 'chat')                   as chat_contacts,
        count(*) filter (where is_resolved)                                 as contacts_resolved,
        count(*) filter (where is_first_contact_resolution)
                                                                            as contacts_first_contact_resolved
    from contacts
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
    from customers c
    left join per_customer p on p.customer_id = c.customer_id
),

bands as (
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

totals as (
    select
        sum(customer_count) as customers_all,
        sum(contacts)       as contacts_all
    from bands
)

select
    b.tier,
    b.customer_count,
    round(100.0 * b.customer_count
          / nullif(t.customers_all, 0), 2)              as customer_share_pct,
    b.avg_lifetime_value,
    b.total_lifetime_value,
    b.customers_with_contact,
    round(100.0 * b.customers_with_contact
          / nullif(b.customer_count, 0), 2)             as contact_rate_pct,
    b.contacts,
    round(100.0 * b.contacts
          / nullif(t.contacts_all, 0), 2)               as contacts_share_pct,
    round(b.contacts::numeric
          / nullif(b.customers_with_contact, 0), 2)     as contacts_per_contacted_customer,
    b.repeat_customers,
    round(100.0 * b.repeat_customers
          / nullif(b.customers_with_contact, 0), 2)     as repeat_contact_pct,
    b.tickets,
    b.voice_contacts,
    b.chat_contacts,
    b.contacts_resolved,
    round(100.0 * b.contacts_resolved
          / nullif(b.contacts, 0), 2)                   as resolution_pct,
    b.contacts_first_contact_resolved,
    round(100.0 * b.contacts_first_contact_resolved
          / nullif(b.contacts, 0), 2)                   as first_contact_resolution_pct
from bands b
cross join totals t
order by case b.tier
             when 'standard' then 1
             when 'plus'     then 2
             when 'premium'  then 3
             when 'vip'      then 4
             else 5
         end
