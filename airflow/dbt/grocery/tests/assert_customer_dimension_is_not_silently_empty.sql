-- The empty-dimension trap, asserted in the one place it can be caught.
--
-- `stg_pos_customers` DEGRADES TO AN EMPTY SET on a slot whose source predates
-- verisim t_2ffb43a0, and every consumer of it degrades with it. That is
-- deliberate and correct — a staging model that `source()`s a missing relation
-- fails to PARSE, and `dbt run --select staging` is one invocation, so one
-- unbuilt relation takes the whole layer down.
--
-- The cost of that design is that an absent dimension and a dimension that is
-- legitimately empty are INDISTINGUISHABLE by row count. And they are not the
-- same thing:
--
--   * "no shopper belongs to a household" is impossible. A household is FORMED
--     from loyalty cards (verisim models/customers.py::backfill_customers), so a
--     populated card table implies a populated dimension. Verisim's live run
--     against a real postgres: 400 cards → 289 households.
--   * "this slot's source has never been regenerated since t_2ffb43a0" was the
--     normal state of both slots on 2026-10-04: dev 106 and test 107 then held
--     68,576 / 1,139,473-transaction data dirs with no pos.customers and no
--     loyalty_members.customer_id at all. Measured 2026-12-14 on test CT107, its
--     source now carries pos.customers (5,383 rows) and stg_pos_customers holds
--     5,371 households.
--
-- So this test asserts the PAIR, in both directions, and each direction has a
-- precondition that makes it vacuous on a pre-card slot. It is the only test in
-- the suite that can tell "this dimension is absent" from "this dimension failed",
-- because that is the one distinction no count or freshness check can make.
--
-- WHAT IT IS FOR. Without it, a stale slot's dimension reads as empty and every
-- downstream report reads as clean: six segments at zero penetration, a household
-- cohort with no members, an RFM cut with nothing to cut. Nothing goes red. A
-- row-count assertion cannot catch it either, because the degradation IS an empty
-- relation and an empty relation passes every count check. Same reasoning as
-- tests/assert_vendor_performance_is_measurable.sql on the vendor side.

with cards as (

    select
        member_id,
        customer_id,
        customer_id_available
    from {{ ref('stg_pos_loyalty_members') }}

),

households as (

    select
        customer_id,
        loyalty_member_count
    from {{ ref('stg_pos_customers') }}

),

-- Only cards the SOURCE gave a household to. On a slot whose API does not serve
-- the column, `customer_id_available` is false for every card and both sides
-- below collapse to zero — which is what makes this file vacuous rather than red
-- on any such slot. Measured 2026-10-04: CT106 and CT107 had no pos.customers.
-- Measured 2026-12-14 on test CT107: stg_pos_customers holds 5,371 households,
-- so both sides are populated there and the file is NOT vacuous.
attributed_cards as (

    select
        c.member_id,
        c.customer_id
    from cards c
    left join households h on h.customer_id = c.customer_id
    where c.customer_id_available = true
      and c.customer_id is not null

),

-- The three facts, counted once. Every branch below is a comparison between
-- them, so they are computed in one place rather than re-aggregated per branch.
tally as (

    select
        (select count(*) from households)                          as household_count,
        (select count(*) from attributed_cards)                    as attributed_card_count,
        (select count(distinct customer_id) from attributed_cards) as attributed_household_count,
        (select count(*) from attributed_cards
          where customer_id not in (select customer_id from households)
        )                                                          as unresolvable_card_count

)

-- The dimension is EMPTY while cards carry households. A populated card table
-- proves the source has the dimension (see the docstring), so an empty
-- stg_pos_customers here is a FAILED LOAD, not an absent relation — and it is the
-- state that would otherwise publish zero-penetration segment reports.
select
    'dimension_empty_but_cards_attributed'      as failure_kind,
    cast(t.attributed_household_count as text)   as offending_id,
    'aggregate'                                 as context_a,
    cast(t.household_count as text)              as context_b,
    'stg_pos_customers holds 0 households but '
        || cast(t.attributed_card_count as text)
        || ' loyalty card(s) carry a customer_id — the dimension failed to load, '
        || 'it is not merely absent'
                                                as detail
from tally t
where t.household_count = 0
  and t.attributed_card_count > 0

union all

-- The dimension is populated but the cards behind it are not in the EDW. Every
-- such household would report loyalty_member_count = 0 and a NULL
-- first_signup_date — a REAL but wrong rollup, which is the specific wrongness
-- `stg_pos_customers` exists to avoid. This is the shape a partial load takes:
-- the customers route commits, the loyalty route is still running or died on its
-- own page.
select
    'households_without_any_attributed_card',
    cast(t.household_count as text),
    'aggregate',
    cast(t.attributed_card_count as text),
    'the dimension holds ' || cast(t.household_count as text)
        || ' household(s) but only ' || cast(t.attributed_card_count as text)
        || ' card(s) resolve to one — the two routes were not walked against the '
        || 'same source state'
                                                as detail
from tally t
where t.household_count > 0
  and t.attributed_card_count = 0

union all

-- The dimension holds FEWER households than the cards name. The per-key rows for
-- this live in assert_customer_households_resolve.sql (HARD-29); this branch is
-- the one-line summary, so a red run states the magnitude next to them.
select
    'dimension_holds_fewer_households_than_cards_name',
    cast(t.unresolvable_card_count as text),
    'aggregate',
    cast(t.household_count || ' vs ' || t.attributed_household_count as text),
    cast(t.unresolvable_card_count as text)
        || ' card(s) name a customer_id that is not in stg_pos_customers ('
        || cast(t.household_count as text) || ' household(s) loaded, '
        || cast(t.attributed_household_count as text) || ' named by cards)'
                                                as detail
from tally t
where t.unresolvable_card_count > 0

-- NOTE ON COVERAGE, so a reader does not have to derive it. The three branches
-- above are the complete positive control, and each one is silent when BOTH sides
-- are zero — which is exactly the pre-card degradation and must stay silent:
--   1. household_count = 0 AND attributed_card_count > 0   → the failed load
--   2. household_count > 0 AND attributed_card_count = 0   → the partial load
--   3. unresolvable_card_count > 0                          → cards name a
--      household the dimension does not hold
-- A fourth "control" branch is deliberately NOT added: it would have to restate
-- one of the three conditions above, and a failing state reported twice is worse
-- than a reader having to look at three lines of SQL.
