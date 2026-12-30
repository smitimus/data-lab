-- Customer segment penetration over the HOUSEHOLD dimension (t_6dbe206b).
-- Grain: ONE ROW PER `segment` (the six household segments pos.customers draws).
--
-- WHY THIS MART EXISTS. raw_pos.customers -> stg_pos_customers -> int_customer_household
-- was built for the household attributes but nothing read the intermediate: the
-- reach map (docs/pdd/reach-map.yml) measured raw_pos.customers as a GAP. This is
-- the mart the intermediate header named (`mart_customer_segment_penetration`),
-- and it publishes the business aggregate the intermediate itself deliberately does
-- not carry: share-of-households, share-of-spend and active-household penetration
-- per segment. Its sibling mart_customer_household_size_profile is the same
-- intermediate aggregated to the OTHER household attribute (household_size); the
-- two grains are disjoint on purpose, because a ratio averaged across a
-- (segment, household_size) cross-tab weights each cell equally and lies.
--
-- WHAT "PENETRATION" IS HERE. active_household_pct is the share of the segment's
-- households that have at least one ATTRIBUTED purchase (int_customer_household
-- .has_attributed_activity). Anonymous shoppers and cards with no customer_id are
-- out of scope BY CONSTRUCTION in the intermediate (its header carries the
-- reasoning), so every denominator in this mart is "households in the dimension",
-- never "every shopper".
--
-- WHY avg_household_spend AND avg_basket_value ARE BOTH PUBLISHED. They answer
-- different questions and a mix-up is silent: avg_household_spend is spend per
-- HOUSEHOLD (denominator = every household in the segment, including the ones with
-- no attributed activity), avg_basket_value is the transaction-weighted average
-- BASKET (lifetime_spend / transaction_count). Both are ratios of the row's own
-- unrounded measures so the published row satisfies the identity exactly
-- (assert_customer_household_marts_reconcile.sql).
--
-- MEASURES ARE LEFT UNROUNDED (household_count, active_household_count,
-- transaction_count, lifetime_spend) so their sums reconcile exactly to
-- int_customer_household; only the angle-style rates and averages are rounded.
-- Percentages are rounded to 1 decimal and may therefore not sum to exactly 100.
--
-- DEGRADES TO AN EMPTY SET on a slot whose source predates verisim t_2ffb43a0:
-- int_customer_household holds zero rows there and a group by over zero rows gives
-- zero rows. That is the honest shape — the alternative (one row per segment of
-- zeroes) would publish six zero-penetration segments as a measurement.
-- assert_customer_dimension_is_not_silently_empty.sql fails the build when cards
-- claim households and the dimension is empty. No current_date or wall clock is
-- read, so a fixed data dir re-derives the same numbers on every run.

{{ config(materialized='table') }}

with households as (
    select
        segment,
        household_size,
        loyalty_member_count,
        transaction_count,
        lifetime_spend,
        has_attributed_activity
    from {{ ref('int_customer_household') }}
),

per_segment as (
    select
        segment,
        count(*)                                        as household_count,
        count(*) filter (where has_attributed_activity) as active_household_count,
        sum(transaction_count)                          as transaction_count,
        sum(household_size)                             as people_count,
        sum(loyalty_member_count)                       as loyalty_cards,
        coalesce(sum(lifetime_spend), 0)                as lifetime_spend
    from households
    group by segment
),

totals as (
    -- One row, read once: the cross join below evaluates it once per query rather
    -- than once per output row (same trick as int_customer_household's snapshot).
    select
        sum(household_count) as total_households,
        sum(lifetime_spend)  as total_spend
    from per_segment
)

select
    s.segment,
    s.household_count,
    round(s.household_count * 100.0 / nullif(t.total_households, 0), 1) as household_share_pct,
    s.active_household_count,
    round(s.active_household_count * 100.0 / nullif(s.household_count, 0), 1) as active_household_pct,
    s.transaction_count,
    s.lifetime_spend::numeric(14, 2) as lifetime_spend,
    round(s.lifetime_spend * 100.0 / nullif(t.total_spend, 0), 1) as spend_share_pct,
    round(s.lifetime_spend / nullif(s.household_count, 0), 2) as avg_household_spend,
    round(s.lifetime_spend / nullif(s.transaction_count, 0), 2) as avg_basket_value,
    round(s.transaction_count * 1.0 / nullif(s.household_count, 0), 2) as avg_transactions_per_household,
    round(s.people_count * 1.0 / nullif(s.household_count, 0), 2) as avg_household_size,
    round(s.loyalty_cards * 1.0 / nullif(s.household_count, 0), 2) as avg_loyalty_cards
from per_segment s
cross join totals t
order by s.household_count desc, s.segment
