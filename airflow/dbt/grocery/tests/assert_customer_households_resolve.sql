-- HARD-29 + SEMA-15, dbt side: every loyalty card that claims a household
-- resolves to one, and every card either resolves or is honestly NULL.
--
-- WHAT THE SOURCE GUARANTEES. `pos.loyalty_members.customer_id` is a real FK to
-- `pos.customers(customer_id)` (verisim schema.sql), and the generator's backfill
-- assigns every card to a household, so verisim's own harness asserts HARD-29
-- (the FK resolves) and SEMA-15 (a dimension with holes is not a dimension) at
-- the source. This asserts the same two facts where they actually matter for
-- data-lab: in the EDW, after two routes walked the source at different moments.
--
-- WHY IT IS A SINGULAR TEST AND NOT A `relationships` TEST. A `relationships` test
-- on stg_pos_loyalty_members.customer_id would be VACUOUS AND MISLEADING on a
-- pre-card slot. Measured 2026-10-04 on test CT107: stg_pos_loyalty_members holds
-- 68,576 rows, every customer_id a typed NULL from the compile-time probe,
-- while stg_pos_customers is EMPTY — so a relationships test passes on zero
-- checked rows and looks like proof the FK holds. On a post-card slot the same
-- test is the only thing that proves it. A singular test states its own
-- precondition (`customer_id_available`) and is vacuous for the right reason.
--
-- The gate is therefore the whole point of this file: without it the same test
-- would fail both current slots red for a condition exactly as true as "the
-- customer dimension has not been generated yet".

with cards as (
    select
        member_id,
        customer_id,
        customer_id_available,
        signup_date
    from {{ ref('stg_pos_loyalty_members') }}
),

households as (
    select customer_id
    from {{ ref('stg_pos_customers') }}
),

-- Only cards the SOURCE gave a customer_id to. On a slot where the API does not
-- serve the column at all, every card is NULL here and the test is vacuous.
checked as (
    select
        c.member_id,
        c.customer_id,
        h.customer_id as resolved_customer_id
    from cards c
    left join households h on h.customer_id = c.customer_id
    where c.customer_id_available = true
)

-- HARD-29: a card names a household that does not exist in the dimension. This is
-- the one that must never be tolerated: a segment lookup on it yields NULL and
-- the transaction behind it silently drops out of every segment report.
select
    'customer_id_unresolvable'                      as failure_kind,
    c.member_id                                     as offending_id,
    c.customer_id                                   as context_a,
    'card belongs to household ' || c.customer_id
        || ' but that customer_id is not in stg_pos_customers'
                                                     as detail
from checked c
where c.customer_id is not null
  and c.resolved_customer_id is null

union all

-- SEMA-15, the shipped dimension's half: the dimension must not have holes. A
-- household with no card at all cannot exist at the source (a household is FORMED
-- from cards, which is why the LEFT JOIN on that rollup is defensive in the API
-- too), so a zero here means a card row is missing from the EDW — the routes were
-- walked out of order, or a load dropped its page. Either way the household is in
-- the dimension and its cards are not in the warehouse, so its rollup reads 0 and
-- every household-size comparison against it is measuring the gap.
--
-- This is the branch that catches a partial load. Note it is NOT the same as a
-- household with no attributed TRANSACTION, which is legitimate and is what
-- `has_attributed_activity` in int_customer_household records.
--
-- TWO THINGS WERE WRONG HERE AND BOTH SURVIVED A READ-THROUGH. Caught by `dbt
-- test` on CT107, not by reading it:
--
--   1. it selected `c.customer_id` and `c.resolved_customer_id` — but `c` is the
--      `cards` CTE, which has no `resolved_customer_id` (that column exists only
--      on `checked`, the CTE the first branch selects from). Postgres raised
--      `column c.resolved_customer_id does not exist` while PARSING and dbt
--      reported ERROR. The ids in this branch are `h.customer_id` and the
--      unmatched join key — a household that no card names has nothing to select
--      from `c` at all, which is precisely the finding.
--   2. it had no vacuity guard, so on a pre-card slot — where `households` is
--      EMPTY — the LEFT JOIN produced no rows and this branch was silently fine,
--      but the INVERSE mistake was one edit away: had it been written as an inner
--      `not exists` over the cards it would have fired 68,576 times. The guard
--      below is the same `(select count(*) ...) > 0` one the rollup test needed,
--      and the comment there explains why it belongs on the CARD count.
select
    'household_without_any_card',
    h.customer_id,
    h.customer_id,
    'household has no loyalty card in stg_pos_loyalty_members'
from households h
where not exists (
        select 1
        from cards c
        where c.customer_id = h.customer_id
          and c.customer_id_available = true
    )
  and (select count(*) from cards where customer_id_available = true) > 0

union all

-- The mirror of the same fact, stated on the cards: on a slot where the dimension
-- IS served, a card with no household is expected only while its backfill is in
-- flight. This is reported rather than failed — but only when the dimension is
-- demonstrably populated, because on a pre-card slot "every card is NULL" is the
-- documented degradation and not 68,576 findings.
--
-- Two things this arm got wrong on its first run, both caught by `dbt test` on
-- CT107 rather than by reading it, and both left here so the next author does not
-- reintroduce them:
--
--   * it selected `c.resolved_customer_id`, but `resolved_customer_id` is a
--     column of the `checked` CTE only. In THIS arm `c` is the raw `cards` CTE
--     (which has no such column), so Postgres raised `column
--     c.resolved_customer_id does not exist` at PARSE time and dbt reported
--     ERROR — a test that cannot run is not a vacuous test, it is a red build.
--     The offending id here is `h.customer_id`, the household being examined.
--   * it carried the household count in via `cross join (select count(*) as n)`
--     as `hh.n`. A scalar subquery is used instead so every arm of the union has
--     the same FROM surface and the same column names, which is what makes the
--     arms composable at all.
select
    'card_without_household_while_dimension_is_populated',
    c.member_id,
    c.customer_id,
    'dimension is populated (' || cast((select count(*) from households) as text)
        || ' households) but this card has no customer_id'
from cards c
where c.customer_id_available = true
  and c.customer_id is null
  and (select count(*) from households) > 0