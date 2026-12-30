-- Household size profile (t_6dbe206b).
-- Grain: ONE ROW PER `household_size` (people in the household, source CHECK 1..12).
--
-- WHY THIS MART EXISTS. Same gap as its sibling mart_customer_segment_penetration:
-- raw_pos.customers -> stg_pos_customers -> int_customer_household was built and
-- nothing read the intermediate. This mart aggregates it on the OTHER household
-- attribute — household_size — and answers the question the intermediate header
-- names verbatim: "household size vs basket size (do 6-person households shop
-- bigger?)". Both attributes now reach a Superset tile on the Loyalty & Retention
-- dashboard; the reach map (docs/pdd/reach-map.yml) carries both.
--
-- WHY IT IS A SECOND MART AND NOT A COLUMN OF THE SEGMENT ONE. A ratio averaged
-- over a (segment, household_size) cross-tab weights each cell equally: avg of
-- cell averages is not the segment average and not the size average. Each grain
-- gets its own row set so its ratios are the weighted ones a chart can average
-- without lying. Every column here is at household_size grain only.
--
-- household_size IS PEOPLE, NOT CARDS. loyalty_member_count is the cards the
-- household holds (stg_pos_customers computes it from the card feed); the source
-- guarantees household_size >= loyalty_member_count (SEMA-14, asserted at
-- staging by assert_customer_household_size_is_not_card_count.sql). The gap is the
-- people in these households who never joined the programme, published here as
-- unprogrammed_people = sum(household_size - loyalty_member_count) — a
-- non-negative sum whose negativity would mean a broken SEMA-14 upstream.
--
-- avg_basket_value is lifetime_spend / transaction_count (transaction-weighted,
-- NOT an average of per-household averages); avg_household_spend is
-- lifetime_spend / household_count (denominator = every household in the size
-- band, including those with no attributed activity).
--
-- MEASURES ARE LEFT UNROUNDED so their sums reconcile exactly to
-- int_customer_household; only rates and averages are rounded. Percentages are
-- rounded to 1 decimal and may not sum to exactly 100.
--
-- DEGRADES TO AN EMPTY SET on a slot whose source predates verisim t_2ffb43a0
-- (int_customer_household holds zero rows there, so does this mart — never a row
-- of zeroes per size). assert_customer_dimension_is_not_silently_empty.sql fails
-- the build when cards claim households and the dimension is empty. No wall clock
-- is read, so a fixed data dir re-derives identically.

{{ config(materialized='table') }}

with households as (
    select
        household_size,
        loyalty_member_count,
        transaction_count,
        lifetime_spend,
        has_attributed_activity
    from {{ ref('int_customer_household') }}
),

per_size as (
    select
        household_size,
        count(*)                                        as household_count,
        count(*) filter (where has_attributed_activity) as active_household_count,
        sum(transaction_count)                          as transaction_count,
        sum(loyalty_member_count)                       as loyalty_cards,
        sum(household_size - loyalty_member_count)      as unprogrammed_people,
        coalesce(sum(lifetime_spend), 0)                as lifetime_spend
    from households
    group by household_size
),

totals as (
    select
        sum(household_count) as total_households
    from per_size
)

select
    s.household_size,
    s.household_count,
    round(s.household_count * 100.0 / nullif(t.total_households, 0), 1) as household_share_pct,
    s.active_household_count,
    round(s.active_household_count * 100.0 / nullif(s.household_count, 0), 1) as active_household_pct,
    s.transaction_count,
    s.lifetime_spend::numeric(14, 2) as lifetime_spend,
    round(s.lifetime_spend / nullif(s.household_count, 0), 2) as avg_household_spend,
    round(s.lifetime_spend / nullif(s.transaction_count, 0), 2) as avg_basket_value,
    round(s.transaction_count * 1.0 / nullif(s.household_count, 0), 2) as avg_transactions_per_household,
    round(s.loyalty_cards * 1.0 / nullif(s.household_count, 0), 2) as avg_loyalty_cards,
    s.unprogrammed_people
from per_size s
cross join totals t
order by s.household_size
