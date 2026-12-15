-- HARD-29 + SEMA-15, dbt side: every loyalty card that claims a household
-- resolves to one, every household in the dimension has at least one card, and a
-- card with no household fails the build once the dimension is populated.
--
-- SEVERITY: `error`, declared below rather than left to `dbt_project.yml`'s
-- `tests: +severity: error` default, so the tier travels with the file and cannot
-- quietly follow a project-wide change. ALL THREE arms below are load-bearing, and
-- the third — a card with no household — is `error` even though the state is
-- TRANSIENT by construction while a card's household assignment is in flight. That
-- arm's own comment carries the measurement that decides it; the short version is
-- that a card the dimension cannot reach drops its transactions out of every
-- segment report, so a non-zero reading is a hole in the mart's spine and not a
-- note. The prose used to call that arm "reported rather than failed" while the
-- file inherited `error` from the project — a claim that was simply false, which
-- is what t_4e95e354 was filed for. Measured on dev/106 on 2026-12-07 it returns
-- 0 rows, and no `assert_customer_*` test has FAILed or WARNed in the 99
-- `grocery_dbt` runs that slot retains (2026-11-16 .. 2026-12-07), so the hard
-- tier has never made a run red here.
--
-- ARM 2 TAKES A BOUND, NOT A DEMOTION (t_8307c108). Arm 2 below asserted the
-- household set equality as if no read-order window existed, but one does: the
-- ingest reads the CARDS route (`pos_loyalty_members`) BEFORE the customers
-- route (`REFERENCING_ROUTES`, the documented child-then-parent rule), so a
-- household created between the two reads is present in the dimension while the
-- card snapshot cannot name it. That reading was called "the branch that catches
-- a partial load" and the same reading is produced by a healthy generator tick.
-- Three options were on the table — accept the window at `error`, bound it, or
-- demote to `warn`. It is BOUNDED and stays `error`:
--
--   * a household is judged only when its `created_at` is STRICTLY BEFORE
--     `max(_extracted_at)` of `stg_pos_loyalty_members`, the instant the cards
--     route read the source. Anything created at or after that instant was
--     invisible to the card read by construction, so it is in flight, not
--     missing;
--   * `warn` was rejected because the bound removes the only legitimate cause of
--     a card-less household. What remains is a genuine load defect — a dropped
--     page, a truncated card load — and that must stop the build;
--   * `stg_pos_customers.created_at` is carried for this bound (t_8307c108); the
--     raw landzone's `_sdc_extracted_at` cannot serve it, because the customers
--     route is a FULL load and stamps every row with the CURRENT read instant.
--
-- The sibling `assert_customer_rollup_reconciles.sql` asserts the same set
-- equality through `households_without_cards_in_dimension` and carries the SAME
-- clock bound. Bounding one file and not the other would leave the gate red on
-- the in-flight window, which is exactly what the card asked to avoid.
{{ config(severity='error') }}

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
-- would fail a pre-card slot red for a condition exactly as true as "the
-- customer dimension has not been generated yet". Measured 2026-12-14 on test
-- CT107: its source carries pos.customers (5,383 rows) and stg_pos_customers /
-- int_customer_household hold 5,371 households, so the gate is live there.

with cards as (
    select
        member_id,
        customer_id,
        customer_id_available,
        signup_date,
        _extracted_at
    from {{ ref('stg_pos_loyalty_members') }}
),

households as (
    select
        customer_id,
        created_at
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
-- THE TWO READINGS OF A CARD-LESS HOUSEHOLD, AND WHICH ONE THIS ARM JUDGES
-- (t_8307c108). A dropped page or a truncated card load leaves a household in
-- the dimension with none of its cards in the warehouse — a defect whose rollup
-- reads 0 and which every household-size comparison then measures as a gap. The
-- SAME reading is produced by a healthy generator tick that lands between the
-- ingest's two route reads. The cards route reads first, by the documented
-- child-then-parent rule (`REFERENCING_ROUTES` in `airflow/README.md`); the
-- customers route reads ~2.5 s later, and a household created inside that gap
-- cannot be named by any card the earlier read returned. Measured on dev/106
-- 2026-12-07: `raw_pos.loyalty_members` was extracted at
-- 12:32:23.916567+00 and `raw_pos.customers` at 12:32:26.474843+00, 2.56 s
-- apart, cards first.
--
-- So the arm does not judge a household the cards route could not have seen. It
-- keeps a household only when its INSERT clock is STRICTLY BEFORE the cards route
-- read instant. That clock is `stg_pos_customers.created_at`, added for this
-- bound in t_8307c108; the instant is `max(_extracted_at)` of
-- `stg_pos_loyalty_members`. A household with a NULL `created_at` is kept, not
-- dropped: an unreadable clock must not silence a gate. Both sides are cast to
-- `timestamptz` because the landzone stores TEXT and the two relations format
-- their clocks with different offsets — `-05:00` for created_at, `+00:00` for
-- the extraction clock — so a text comparison would compare different offsets.
--
-- The bound is what makes `error` defensible instead of a tolerated flake, and
-- `tools/check_customer_tests_are_live.py` carries a case for each side of it: a
-- household created BEFORE the read still fires this branch, one created AT the
-- read instant is suppressed (and its absence from the returned set is what that
-- case asserts), and one whose `created_at` is NULL still fires — the fail-closed
-- half, which that control also pins (removing the `is null` disjunct reds it with
-- MISSING `household_without_any_card`).
--
-- TWO THINGS WERE ALSO WRONG HERE AND BOTH SURVIVED A READ-THROUGH. Caught by
-- `dbt test` on CT107, not by reading it:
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
  -- Read-order bound: judge only households the cards route could have seen.
  and (
        h.created_at is null
        or h.created_at::timestamptz
            < (select max(_extracted_at::timestamptz) from cards)
      )

union all

-- The mirror of the same fact, stated on the cards: a card with no household.
-- This FAILS the build (`severity: error`, declared at the top of this file). It
-- used to say "reported rather than failed" while carrying no `config()` at all,
-- so the project default gated it — prose and behaviour disagreed (t_4e95e354).
-- The prose was the part that was wrong: a card with no `customer_id` cannot reach
-- a segment, so its transactions silently drop out of every segment report. That is
-- the hole verisim's own harness names on the source side — "a card with no
-- customer is a hole in the mart's spine"
-- (grocery/generator/tests/test_customers_dimension.py) — and the source asserts
-- `unlinked == 0` after its backfill, so the EDW state is meant to be zero.
--
-- THE STATE IS TRANSIENT BY CONSTRUCTION AND THE TIER IS STILL `error`. verisim
-- writes a new card in the POS batch and links it to a household one step later:
-- `models/pos.py` inserts into `pos.loyalty_members` with no `customer_id` and
-- COMMITS that batch, then `main.py` calls `customers.backfill_customers`, which
-- creates the household and sets the link and COMMITS again. A reader landing
-- between the two commits sees exactly this arm's condition on a fully populated
-- dimension, and the next tick heals it.
--
-- WHAT DECIDED IT WAS THE MEASUREMENT, NOT THE SHAPE OF THE RACE. Measured
-- 2026-12-07 on dev/106: 0 rows here over 7,599 households / 9,023 cards; raw
-- `pos.loyalty_members` carries 0 NULL and 0 blank `customer_id`; the source at
-- that instant held 9,031 cards with 0 unlinked. Across the 99 `grocery_dbt` runs
-- the slot retains (2026-11-16 .. 2026-12-07) no `assert_customer_*` test has
-- FAILed or WARNed. A gate that has never fired on a live generator is not the
-- "permanently red for a race that heals" shape (t_e8dd729a), so demoting it would
-- cost the only assertion that catches a card nothing can attribute. The day the
-- window stops healing, the build should stop with it.
--
-- The arm is exercised by `tools/check_customer_tests_are_live.py`, which seeds a
-- NULL-linked card alongside a populated dimension and asserts that this arm's
-- `card_without_household_while_dimension_is_populated` is among the rows it
-- returns — so "0 rows" here is a measurement and not a decorative assertion.
--
-- It stays vacuous on a pre-card slot for two independent reasons, and both are
-- load-bearing: `customer_id_available = true` excludes every row on a slot whose
-- API does not serve the column (the 68,576 typed NULLs measured on CT107
-- 2026-10-04 are the documented degradation, not findings), and
-- `(select count(*) from households) > 0` keeps a *populated* card table against an
-- EMPTY dimension out of this arm — that state is
-- assert_customer_dimension_is_not_silently_empty.sql's finding, and "a card with
-- no household" cannot be judged while there is no dimension to be absent from.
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
--     The offending id in THIS arm is `c.member_id`, the card with no household;
--     `h.customer_id` belongs to the household-side arm above.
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