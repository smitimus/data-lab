-- SEMA-14, dbt side: a household's `household_size` is not LESS THAN the number of
-- loyalty cards it holds.
--
-- THE DIRECTION IS THE WHOLE ASSERTION, and getting it backwards produces a test
-- that is either permanently red or permanently green. `household_size` is PEOPLE;
-- `loyalty_member_count` is CARDS. A household legitimately holds fewer cards than
-- people — the children and students in it never signed up — so:
--
--   household_size >= loyalty_member_count     <- load-bearing, this test
--   household_size <= loyalty_member_count     <- permanently false, except for
--                                                 the single-member households
--                                                 where the two happen to agree
--   household_size  = loyalty_member_count     <- permanently false too
--
-- Verisim asserts the same rule at the source as SEMA-14, against a real postgres:
-- 400 seeded cards → 289 households, 82 of them multi-card, mean household_size
-- 2.57, cap respected.
--
-- WHY IT NEEDS AN ASSERTION AT ALL when neither column is a FK or a CHECK: both
-- sides are cross-table. `household_size` is a column of pos.customers,
-- `loyalty_member_count` is the LEFT JOIN from pos.loyalty_members, and nothing in
-- the schema relates them — so a generator regression that started drawing
-- household_size from a distribution narrower than the card counts would be caught
-- by nothing else in the warehouse.
--
-- AND WHY A MART MUST NOT INFER ONE FROM THE OTHER. The gap between the two is real
-- signal: it is how many people in the household are not in the programme. It is
-- carried as a derived measure by whoever needs it, never collapsed.

with households as (
    select
        customer_id,
        household_size,
        segment,
        loyalty_member_count,
        source_relation_available
    from {{ ref('stg_pos_customers') }}
)

-- A household cannot hold more cards than people. `loyalty_member_count` is
-- coalesced to 0 upstream precisely so this comparison cannot be made vacuous by
-- a NULL.
select
    'household_size_below_card_count'             as failure_kind,
    customer_id                                   as offending_id,
    cast(loyalty_member_count as text)             as context_a,
    segment                                       as context_b,
    'household_size ' || cast(household_size as text)
        || ' is below its ' || cast(loyalty_member_count as text)
        || ' loyalty card(s) — a household cannot hold more cards than people'
                                                     as detail
from households
where loyalty_member_count > household_size

union all

-- The companion bound, and it is NOT symmetry for its own sake: a count far above
-- the household size is the shape a card got assigned to the wrong household (two
-- households have had their cards collapsed onto a single key). The source
-- invariant does not cap this — household_size is CHECKed to 1..12 and a
-- household card count is not CHECKed at all — so an unbounded join error lands
-- here rather than in the database. The threshold is deliberately loose (more
-- than 4x) because the real
-- upper bound is unknowable from this side: a household of 4 legitimately holds 4
-- cards, and the source caps SIZE at 12, not card count.
--
-- Reported, not failed on severity, because a legitimate multi-generational
-- household is possible and this project has no business rule that forbids it.
select
    'card_count_far_above_household_size',
    customer_id,
    cast(loyalty_member_count as text),
    segment,
    'household holds ' || cast(loyalty_member_count as text) || ' cards for '
        || cast(household_size as text) || ' people — cards may have been '
        || 'assigned to the wrong household'
from households
where loyalty_member_count > household_size * 4

union all

-- A household with NO card. Reported rather than failed: the source cannot produce
-- one (a household is FORMED from cards), so a zero means an EDW-side gap — the
-- two routes were walked far enough apart in time that the card row has not
-- landed. assert_customer_households_resolve.sql names the same condition from the
-- card side; this names it from the dimension side, where a consumer reading a
-- segment report would see it.
--
-- Vacuous on a pre-card slot, and the `(select count(*) from cards)` guard is what
-- makes it so: with zero cards carrying a household, EVERY household would
-- otherwise satisfy "has no card", which is the documented degradation reported as
-- a finding. The identical bug shipped in assert_customer_rollup_reconciles.sql on
-- its first run and FAILED the build on CT107 — the fix belongs in both, and it
-- belongs in the card count rather than the household count because the cards are
-- the side that is legitimately empty.
select
    'household_without_cards',
    customer_id,
    '0',
    segment,
    'household is in the dimension but no loyalty card resolves to it'
from households
where loyalty_member_count = 0
  and (select count(*) from {{ ref('stg_pos_loyalty_members') }}
       where customer_id_available = true
         and customer_id is not null) > 0