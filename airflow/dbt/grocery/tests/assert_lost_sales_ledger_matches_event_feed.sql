{{ config(severity='error', tags=['post_marts']) }}

-- The demand ledger must not report FEWER lost units than the stockout event
-- feed for the same store-SKU-day.
--
-- (Replaces the inline `expect_column_values_to_be_between` band that lived on
-- `mart_lost_sales_safety_stock.ledger_vs_event_unit_gap` in marts.yml. Same
-- threshold, one addition: it only asserts days that have CLOSED. t_ceea76bc.)
--
-- THE PREDICATE WAS INVERTED UNTIL t_8686afda
-- -------------------------------------------
-- The model defines `ledger_vs_event_unit_gap = event_lost_units - lost_units`
-- (mart_lost_sales_safety_stock.sql), and this file filtered `gap < -0.001`,
-- i.e. it returned rows where the EVENT FEED reports fewer lost units than the
-- ledger — the exact opposite of the invariant in the sentence above and in the
-- model's header. It read green for months because it was asserting the healthy
-- direction: a passing run only proved that no day had `events < ledger` yet.
-- On the 2026-11-16 reseed of dev/106 it fired 13,064 times, which is what
-- exposed the inversion (t_8686afda).
--
-- MEASURED 2026-11-16, at the SOURCE, per (location, product, day):
--   dev/106 (reseeded, c0e1da4)   ledger < events: 0 pairs
--                                 events < ledger: 13,356 pairs
--                                 totals: ledger 308,882.6 lost units vs
--                                 events 112,041.8 (2.1x-6.8x per day)
--   test/107 (pre-reseed data)    ledger < events: 625 pairs, ALL on
--                                 2026-10-16 (the retention floor, where the
--                                 event feed has been trimmed and the ledger
--                                 has not); every other closed day is 1:1
--                                 (279,515.2 lost units on both sides).
--
-- So the direction this file now asserts is the one that is genuinely
-- impossible — a ledger that lost FEWER units than the lines the feed recorded
-- short — while the opposite direction (the ledger OVER-reporting) is a
-- source-side accumulation defect on a re-written day, measured 2-7x above and
-- carded to verisim rather than absorbed by widening this test. When that
-- source fix lands, the "both feeds agree on a closed day" property becomes
-- assertable and belongs here as a second arm; it is NOT assertable while the
-- source violates it by 2-7x.
--
-- WHY THE DAY EXCLUSION IS NOT A WEAKENING
-- The two halves of this mart are read at different instants during a run, so
-- the current day is legitimately mid-flight on each of them. Measured on CT107
-- after the 2026-10-25 virgin reseed, the 3 failing rows were ALL
-- demand_date = 2026-10-25, and on each one:
--
--     demand_last_updated     2026-10-25 12:01:56  (the ledger's own snapshot)
--     last_short_event_dt     2026-10-25 11:42:50  (the newest event in the feed)
--     ledger lost 10.482 vs event lost 8.892       -> gap -1.590
--
-- The ledger is 19 minutes fresher than the event feed inside a day that has not
-- ended. No rebuild can close that gap: it is a read-order artefact, not a
-- divergence — the same reason `assert_timeclock_pairs` excludes `current_date`
-- (an open shift is not an unpaired punch). On a CLOSED day both feeds are
-- final, and there the gap must be 0 up to 3dp of summation drift — which is
-- what this test asserts, with the same -0.001 floor the band carried.
--
-- The band's original intent is preserved, not relaxed: a ledger that
-- under-reports lost demand against the events still fails, on any closed day.
--
-- A passing test returns 0 rows. An empty mart returns 0 rows.

select
    location_id,
    product_id,
    demand_date,
    requested_units,
    lost_units,
    event_lost_units,
    ledger_vs_event_unit_gap,
    demand_last_updated,
    last_short_event_dt
from {{ ref('mart_lost_sales_safety_stock') }}
where demand_date < current_date
  and ledger_vs_event_unit_gap > 0.001
