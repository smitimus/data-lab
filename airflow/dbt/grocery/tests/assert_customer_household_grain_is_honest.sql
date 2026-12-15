-- The customer-grain model must not invent a household out of unattributed
-- transactions, and must not report a household as shopping when nothing is
-- attributed to it.
--
-- `int_customer_household` is the model RFM cohorts, basket affinity and segment
-- penetration hang off, so its grain is the thing every one of those inherits. A
-- wrong grain here is not one bad table — it is a wrong denominator in every
-- report built on it. Three ways that happens, and each is asserted here:
--
--   1. ANONYMOUS SPEND BECOMES ONE HOUSEHOLD. The join chain is
--      transactions -> loyalty_members -> customers, and both hops can lose rows.
--      A card with no customer_id has no household, and a transaction with no
--      member_id has no card. The natural but catastrophic mistake is to group the
--      losers by their NULL: it yields exactly one "household" holding every
--      anonymous transaction in the estate, which is the largest household in the
--      book and belongs to nobody. The model holds zero rows for it instead, and
--      this asserts no household row is keyed on a NULL customer_id.
--   2. A HOUSEHOLD WITH NO ATTRIBUTED TRANSACTION CLAIMS TO HAVE SPENT.
--      lifetime_spend is NULL there by design, not 0 — a zero would be a claim
--      about a household that shopped and spent nothing. And it must not be
--      reported as an average over an empty set, which is the other half of the
--      same fabrication.
--   3. A COHORT CUT ON A STALE SLOT PUBLISHES CLEANLY. The model holds ZERO rows
--      on a slot with no customer dimension, and dimension_present is false on
--      every row it does hold. A mart that filters to `has_attributed_activity`
--      and reports "0 active households" is answering a question about a dimension
--      that is not there — so the flag has to be observable, which is what the
--      last branch pins.
--
-- VACUOUS ON A PRE-CARD SLOT: on a slot whose stg_pos_customers is empty this
-- model is empty and every branch returns zero rows. That is the designed
-- degradation, and assert_customer_dimension_is_not_silently_empty.sql is what
-- distinguishes it from a failed load.
--
-- Tagged post_marts (AGENTS.md, same shape as
-- assert_transport_route_cost_matches_distance). Its only ref,
-- `int_customer_household`, is an INTERMEDIATE model: it is outside the `staging`
-- path selector dbt_test_staging runs, and it is not a mart, so neither the
-- staging step (eager indirect selection only pulls a test in when one of its
-- ref'd models is in the picked set, and an intermediate model never is) nor the
-- `marts` step reaches it. Without the tag this file sits in NO dbt test step
-- and every arm is dead in the pipeline. `post_marts` is what dbt_test_marts
-- selects, and it runs after run_intermediate, so the table this reads is never
-- stale.
{{ config(severity='error', tags=['post_marts']) }}

with households as (

    select
        customer_id,
        segment,
        household_size,
        loyalty_member_count,
        transaction_count,
        lifetime_spend,
        avg_transaction_value,
        has_attributed_activity,
        dimension_present
    from {{ ref('int_customer_household') }}

)

-- A household keyed on nothing. The model holds zero rows here by construction,
-- so this is the assertion that keeps it that way: it fires the moment someone
-- groups the unmatched cards by their NULL customer_id.
select
    'household_keyed_on_null'                     as failure_kind,
    coalesce(customer_id, 'NULL')                 as offending_id,
    coalesce(segment, 'NULL')                      as context_a,
    cast(coalesce(transaction_count, 0) as text)   as context_b,
    'a household row has a NULL customer_id — every anonymous transaction has '
        || 'been collapsed into one household'
                                                     as detail
from households
where customer_id is null

union all

-- A household claiming activity with no transaction behind it.
select
    'activity_claimed_without_transactions',
    customer_id,
    coalesce(segment, 'NULL'),
    cast(coalesce(transaction_count, 0) as text),
    'has_attributed_activity is true with transaction_count = '
        || cast(coalesce(transaction_count, 0) as text)
from households
where has_attributed_activity = true
  and coalesce(transaction_count, 0) = 0

union all

-- A household with no activity that still carries spend or an average. Both are
-- the fabrication in different clothes: 0 spend asserts a purchase of nothing,
-- and an average over no rows asserts a typical basket for a household with none.
select
    'spend_claimed_without_activity',
    customer_id,
    coalesce(segment, 'NULL'),
    coalesce(lifetime_spend::text, 'NULL'),
    'lifetime_spend / avg_transaction_value is set on a household with '
        || 'has_attributed_activity = false; it must be NULL, not zero'
from households
where has_attributed_activity is false
  and (lifetime_spend is not null or avg_transaction_value is not null)

union all

-- The reverse: real activity with no spend. A transaction with a NULL total is
-- legitimate in this feed (a fully-discounted basket nets to 0, and a zero-total
-- row exists), so this reports the count rather than asserting spend > 0 — but a
-- household with attributed transactions and NO spend figure at all means the sum
-- came back NULL, which is a defect rather than a fact about the shopper.
select
    'activity_without_a_spend_figure',
    customer_id,
    coalesce(segment, 'NULL'),
    cast(transaction_count as text),
    'attributed transactions but lifetime_spend is NULL'
from households
where has_attributed_activity = true
  and lifetime_spend is null

union all

-- The flag itself, so its absence is a test failure rather than a silently
-- missing column. A NULL dimension_present would mean a consumer could not tell a
-- provisional row from a measured one, which is the whole point of carrying it.
select
    'dimension_present_is_not_a_boolean',
    cast(customer_id as text),
    coalesce(cast(dimension_present as text), 'NULL'),
    null,
    'dimension_present must be true/false on every row, never NULL'
from households
where dimension_present is null

union all

-- A household holding more cards than people would be the same fabrication as in
-- assert_customer_household_size_is_not_card_count.sql, restated here because the
-- MART is what a consumer reads and this is the grain they inherit it at. Carried
-- rather than re-derived: the rollup comes from the dimension.
select
    'household_holds_more_cards_than_people',
    customer_id,
    coalesce(segment, 'NULL'),
    cast(loyalty_member_count as text),
    'loyalty_member_count ' || cast(loyalty_member_count as text)
        || ' on a household of ' || cast(household_size as text) || ' people'
from households
where loyalty_member_count > household_size