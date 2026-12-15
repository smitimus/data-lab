-- SEVERITY: `error`, declared here rather than left to `dbt_project.yml`'s
-- `tests: +severity: error` default, so the tier travels with the file and cannot
-- quietly follow a project-wide change. Five of the six customer tests declare
-- their tier in-file — this one, `assert_customer_households_resolve.sql`
-- (t_4e95e354), the SEMA-14 pair split in t_7dfdbc73, and
-- `assert_customer_household_grain_is_honest.sql` (t_4f09260b, which also
-- carries `tags=['post_marts']`) — while only
-- `assert_customer_dimension_is_not_silently_empty.sql` still inherits the
-- project default: the same `error` today, but the tier would follow a change
-- to it.
--
-- ONE ARM IS CLOCK-BOUNDED (t_8307c108). `households_without_cards_in_dimension`
-- asserts the same set equality as `assert_customer_households_resolve.sql` arm 2,
-- so it inherits the same read-order race: the ingest reads the cards route BEFORE
-- the customers route, and a household created between the two reads is present
-- in the dimension while the card snapshot cannot name it. That arm therefore
-- judges only households whose `created_at` is STRICTLY BEFORE the cards route's
-- read instant (`max(_extracted_at)` of `stg_pos_loyalty_members`). The other
-- three arms need no bound — a card naming an absent household cannot be produced
-- by the window (the parent read after the child always contains it), and the two
-- rollup arms join households to cards they actually hold.
{{ config(severity='error') }}

-- The computed rollups are a MEASUREMENT, so they get reconciled against the cards.
--
-- `loyalty_member_count` and `first_signup_date` are deliberately NOT columns of
-- pos.customers (verisim: "a stored copy goes stale the moment a second card joins
-- the household"), and this layer recomputes them with its own LEFT JOIN rather
-- than trusting the API's convenience rollup. A recomputation that nobody checks
-- against the thing it claims to measure is just a second guess, so this asserts
-- three things at once:
--
--   1. every household's recomputed card count equals the count of cards in
--      stg_pos_loyalty_members that name it — the rollup and the fact agree;
--   2. `first_signup_date` is the MINIMUM signup_date over those same cards, so
--      it cannot drift to a later card's date;
--   3. the dimension's households are exactly the set of distinct customer_ids on
--      the cards, in BOTH directions — no household without a card, no card
--      without a household (which is what assert_customer_households_resolve.sql
--      reports per key, and this states as one count).
--
-- It is written as ONE test rather than three files because the three are one
-- reconciliation: a card count that disagrees with the card table, a signup date
-- that is not the minimum, and a household set that differs from the card set are
-- all the same failure seen from three sides.
--
-- VACUOUS ON A PRE-CARD SLOT, for the right reason. `customer_id_available` is
-- false for every card there, so `tally` sees zero attributed cards and every
-- branch's precondition is false. That is not a pass that proves nothing — it is
-- the documented degradation, and
-- tests/assert_customer_dimension_is_not_silently_empty.sql is what fails the
-- build when the dimension is empty AND cards claim households, i.e. when the
-- absence stops being legitimate.

with households as (

    select
        customer_id,
        loyalty_member_count,
        first_signup_date,
        created_at
    from {{ ref('stg_pos_customers') }}

),

-- The cards, counted the same way the dimension counts them: one group per
-- household, over cards that actually name one.
cards_by_household as (

    select
        lm.customer_id,
        count(*)                as card_count,
        min(lm.signup_date)     as first_signup_date
    from {{ ref('stg_pos_loyalty_members') }} lm
    where lm.customer_id_available = true
      and lm.customer_id is not null
    group by lm.customer_id

),

-- Households the cards name, whether or not they are in the dimension.
named_by_cards as (

    select customer_id, card_count, first_signup_date
    from cards_by_household

),

-- The instant the CARDS route read the source, from the raw landzone clock the
-- staging model forwards. This is the read-order bound's clock: the ingest reads
-- `pos_loyalty_members` before `pos.customers`, so any household created at or
-- after this instant was invisible to the card read by construction.
cards_read as (

    select max(_extracted_at::timestamptz) as read_at
    from {{ ref('stg_pos_loyalty_members') }}

)

-- The recomputed card count disagrees with the cards that name this household.
select
    'card_count_disagrees'                          as failure_kind,
    h.customer_id                                   as offending_id,
    cast(h.loyalty_member_count as text)             as context_a,
    cast(c.card_count as text)                       as context_b,
    'dimension says ' || cast(h.loyalty_member_count as text)
        || ' card(s), the card table holds ' || cast(c.card_count as text)
        || ' for that household'
                                                     as detail
from households h
join cards_by_household c on c.customer_id = h.customer_id
where h.loyalty_member_count <> c.card_count

union all

-- The signup date is not the earliest card's. Reported as a DATE comparison, not
-- a string one, so it cannot pass on a formatting difference.
--
-- The NULL case is included and is a real finding: a household with cards must
-- have an entry date, and a NULL here means the join produced a household with a
-- count but no dates.
select
    'first_signup_date_is_not_the_earliest_card',
    h.customer_id,
    cast(h.first_signup_date as text),
    cast(c.first_signup_date as text),
    'dimension says first_signup_date = '
        || coalesce(cast(h.first_signup_date as text), 'NULL')
        || ' but the earliest card signed up '
        || coalesce(cast(c.first_signup_date as text), 'NULL')
from households h
join cards_by_household c on c.customer_id = h.customer_id
where h.first_signup_date is distinct from c.first_signup_date

union all

-- The household SET differs, in the direction the cards name one that the
-- dimension does not hold. Summarised as a count; the keys are in
-- assert_customer_households_resolve.sql.
--
-- THIS BRANCH SHIPPED BROKEN THREE TIMES and the sequence is the whole lesson,
-- so all three are recorded. Each was caught by `dbt test` on CT107, not by
-- reading it.
--
--   1. No guard at all: `not exists` against an empty `households` is vacuously
--      true for every card, so on a pre-card slot this reported "0 customer_id(s)
--      … are not in stg_pos_customers" and failed the build on the documented
--      degradation.
--   2. Guard added as `where (select count(*) from named_by_cards) > 0 and not
--      exists (...)`. No better: a bare aggregate with no GROUP BY ALWAYS returns
--      exactly one row, so `WHERE` filters the INPUT and the aggregate then emits
--      its single row with value 0 — a failing row reporting "0".
--   3. Guard moved INSIDE the aggregate as `count(*) filter (where …)`. Still
--      wrong, and the mistake worth remembering: **`filter` changes what is
--      COUNTED, not whether a row is returned.** The aggregate still emits one
--      row, now carrying a genuine 0, and dbt judges a test on row PRESENCE — so
--      a test reporting zero offending rows still reads as FAIL.
--
-- THE OPERATOR THAT ACTUALLY WORKS IS `HAVING`. With no GROUP BY, `HAVING` filters
-- the single aggregate row, so zero matching rows means `count(*) > 0` is false
-- and NO row is emitted at all — which is what "nothing to report" has to look
-- like for a dbt test.
--
-- THE RULE, for the next author of any `assert_*` in this repo: a count-based
-- finding must suppress the ROW, not just the value. That means `having count(*)
-- > 0` on a bare aggregate. `where` filters inputs, `filter` filters what is
-- counted, and neither of them stops the row. A finding that selects offending
-- KEYS (the three branches above) does not need any of this — prefer that shape.
select
    'households_on_cards_absent_from_dimension',
    'aggregate',
    cast(count(*) as text),
    null,
    cast(count(*) as text)
        || ' customer_id(s) on loyalty cards are not in stg_pos_customers'
from named_by_cards n
where not exists (
        select 1 from households h where h.customer_id = n.customer_id
    )
having count(*) > 0

union all

-- ...and the other direction: a household in the dimension no card names. Its
-- rollup is a zero, which is a claim about the household rather than an absence.
-- Same `having` treatment for the same reason.
--
-- This branch does NOT need a card-count precondition: it iterates `households`,
-- which is empty on a pre-card slot, so `having count(*) > 0` suppresses the row
-- and the degradation stays silent for the right reason.
--
-- IT DOES NEED THE READ-ORDER BOUND (t_8307c108). A household created between the
-- two route reads is in this dimension and cannot be named by a card the earlier
-- read returned; that is a healthy generator tick, not a missing card. So a
-- household is counted only when `created_at` is STRICTLY BEFORE the cards route's
-- read instant. A NULL `created_at` is kept — an unreadable clock must not silence
-- a gate. Both sides are cast to `timestamptz` because the landzone stores TEXT
-- and the two relations format their clocks with different offsets.
select
    'households_without_cards_in_dimension',
    'aggregate',
    cast(count(*) as text),
    null,
    cast(count(*) as text)
        || ' household(s) in stg_pos_customers have no loyalty card naming them'
from households h
where not exists (
        select 1 from cards_by_household c where c.customer_id = h.customer_id
    )
  and (
        h.created_at is null
        or h.created_at::timestamptz < (select read_at from cards_read)
      )
having count(*) > 0