-- SEMA-15 / source CHECK: a short-ship's three quantities are ONE fact in three
-- places. `inv.short_ship_events` carries
--     CHECK (quantity_short = quantity_requested - quantity_picked)
--     CHECK (quantity_picked <= quantity_requested)
--
-- This is a singular test and not three column tests because the assertion is a
-- RELATIONSHIP between three columns. No per-column expectation can say "these
-- three are consistent with each other" — it can only say each is non-null or in
-- range, and three individually-plausible numbers that do not add up is exactly
-- the defect.
--
-- SCALE, and why the comparison is exact rather than tolerant. The source columns
-- are NUMERIC(8,3) and the generator rounds to 3dp at every step, so
-- `requested - picked` is exact at that scale. The tolerance below is therefore
-- 0.0005 — half of the last significant digit, i.e. the only value a correct row
-- can produce through a float round-trip. Widening it to "0.01" would silently
-- pass a row that is wrong by up to a hundredth of a unit, which on a
-- thousand-case pallet is ten cases of unaccounted shortfall.
--
-- VACUOUS ON A SLOT PREDATING t_57b1a1ab: the model degrades to zero rows, and
-- zero rows cannot fail. That is the intent — see the header of
-- stg_inv_short_ship_events.sql for why an empty short-ship feed must never be
-- read as a clean vendor book.

with shorts as (
    select * from {{ ref('stg_inv_short_ship_events') }}
),

-- Rows where the three quantities disagree, at the source's own scale.
balance_off as (
    select
        short_ship_id,
        supplier_id,
        product_id,
        location_id,
        quantity_requested,
        quantity_picked,
        quantity_short,
        quantity_balance_gap,
        round(quantity_requested - quantity_picked, 3) as expected_short
    from shorts
    where abs(quantity_balance_gap) > 0.0005
       or abs(quantity_short - round(quantity_requested - quantity_picked, 3)) > 0.0005
),

-- Rows where more was picked than was asked for. This is the other half of the
-- source's CHECK pair, kept as a separate branch so a failure names WHICH
-- invariant broke rather than reporting one undifferentiated set.
over_picked as (
    select
        short_ship_id,
        supplier_id,
        quantity_requested,
        quantity_picked
    from shorts
    where quantity_picked > quantity_requested
),

-- A row claiming a shortfall of zero, or a negative one, is not a short-ship at
-- all — the source CHECKs quantity_short > 0. Asserted here as well as by the
-- column expectation on stg_inv_short_ship_events, because THIS test is the one
-- that runs where someone reads the reconciliation and a non-positive shortfall
-- would make `picked / requested` report a fill rate above 100%.
no_shortfall as (
    select
        short_ship_id,
        supplier_id,
        quantity_requested,
        quantity_picked,
        quantity_short
    from shorts
    where quantity_short <= 0
       or quantity_picked < 0
       or quantity_requested <= 0
)

select 'quantity_balance' as failure_kind,
       short_ship_id       as offending_id,
       supplier_id,
       product_id          as context_a,
       location_id         as context_b,
       'requested - picked != quantity_short' as detail
from balance_off

union all

select 'picked_exceeds_requested',
       short_ship_id,
       supplier_id,
       quantity_requested::text,
       quantity_picked::text,
       'quantity_picked > quantity_requested'
from over_picked

union all

select 'no_actual_shortfall',
       short_ship_id,
       supplier_id,
       quantity_requested::text,
       quantity_picked::text,
       'a short line must carry a positive quantity_short'
from no_shortfall
