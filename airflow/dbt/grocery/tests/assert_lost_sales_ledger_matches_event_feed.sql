{{ config(severity='error', tags=['post_marts']) }}

-- THE DEMAND LEDGER AND THE STOCKOUT EVENT FEED MUST AGREE ON A CLOSED DAY.
-- Both directions, per (location_id, product_id, demand_date), tolerance 0.001.
--
-- `ledger_vs_event_unit_gap` in mart_lost_sales_safety_stock is
-- `event_lost_units - lost_units` (the model sums the event feed beside the
-- ledger column, so a POSITIVE value means the events found more lost demand
-- than the ledger recorded). This file returns every row where |gap| > 0.001 on
-- a day that has closed, tagged with which side is short:
--
--   ledger_under_reports   gap >  0.001   the events lost more than the ledger
--   ledger_over_reports    gap < -0.001   the ledger lost more than the events
--
-- The MART is the right place to assert it rather than the two staging models:
-- `lost_units` / `lost_value` / `fill_rate` are the published columns (they are
-- what mart_lost_sales_safety_stock exists for), and a gap that is visible on
-- the row but not asserted here is a number a consumer can quote.
--
-- BOTH ARMS. The under-report arm is the original band (t_ceea76bc, moved out of
-- marts.yml) and has always been assertable: the source's own CHECK constraints
-- (`sku_demand_quantities_balance`, `stockout_quantities_balance`) make it
-- impossible for a day's event feed to out-report its ledger. The over-report
-- arm was NOT assertable until 2026-11-16, and the reason is worth recording,
-- because reading the old header is otherwise how someone concludes the property
-- is still in doubt:
--
--   inv.sku_demand_daily is written with
--     ON CONFLICT (location_id, product_id, demand_date) DO UPDATE
--       SET ... lost_units = lost_units + EXCLUDED.lost_units
--   so a RE-GENERATED day kept the ledger row it replaced and added the new one
--   on top, while the event feed — which the forced-backfill clear DID empty —
--   was rewritten from scratch. A forced backfill over an already-written window
--   therefore inflated the ledger by the number of passes, and only in this
--   direction: the ledger OVER-reports.
--
-- MEASURED, per (store, SKU, day) at the source, before the fix:
--   dev/106  2026-11-16   ledger 309,481.4 lost units vs events 112,640.7
--                         (2.75x overall; 1.90x - 8.05x per closed day;
--                          13,064 offending pairs, every one on the ledger side)
--   dev/106  2026-10-26   same shape at 2.1x - 6.8x, 13,356 pairs (t_8686afda)
--   test/107 2026-11-16   written ONCE: 279,515.2 lost units on BOTH sides, 1:1
--                         on every closed day above the retention floor, and
--                         0 SEMA-37 pairs
-- After the fix and the repair of 106 (data-lab t_8f558385 — forced backfill over
-- 2026-10-17..2026-11-16 on an image carrying verisim 160c473, then a
-- full-reload ingest + dbt):
--   dev/106  2026-11-16   every one of the 31 closed days reads 1.00x — ledger
--                         154,524.1 lost units = events 154,524.1 — across 44,546
--                         closed-day rows, |gap| max 0.000, and 0 rows from
--                         EITHER arm below. The pre-repair marts were still
--                         standing when the repair ran, which is the sharper
--                         measurement: the OLD file (under-report arm only) read
--                         GREEN against them with 0 rows while the over-report
--                         arm returned 13,064 rows (min gap -68.2) — the same
--                         13,064 pairs the source survey counted. The post-repair
--                         totals are a fresh draw, NOT a subset of the pre-repair
--                         feed: the re-generated days were rewritten from hour 0.
--
-- THE FIX IS UPSTREAM OF THIS EDW (verisim 160c473, t_7e719944, PR #32): the
-- forced-backfill clear now deletes inv.sku_demand_daily over the same window it
-- already emptied inv.stockout_events for, and run_backfill resets a day it
-- writes from hour 0; the source asserts the same property as SEMA-37 in
-- grocery/generator/sql/check_cross_schema_integrity.sql. There is no in-place
-- EDW repair — requested_units/fulfilled_units are not recoverable from the
-- event feed — so a slot re-ingested BEFORE the repair keeps the inflated numbers
-- until it is re-generated on an image that carries 160c473. That is a re-ingest
-- fact, not a tolerance: do not widen this test for such a slot, re-generate it
-- (POST /{industry}/generator/start {"mode":"backfill","force":true,
-- "backfill_start":…,"backfill_end":…}, then a full-reload ingest).
--
-- WHY A CLOSED DAY IS NOT A WEAKENING. The two halves of this mart are read at
-- different instants during a run, so the current day is legitimately mid-flight
-- on each of them. Measured on CT107 after the 2026-10-25 virgin reseed, the 3
-- failing rows were ALL demand_date = 2026-10-25, and on each one:
--
--     demand_last_updated     2026-10-25 12:01:56  (the ledger's own snapshot)
--     last_short_event_dt     2026-10-25 11:42:50  (the newest event in the feed)
--     ledger lost 10.482 vs event lost 8.892       -> gap -1.590
--
-- The ledger is 19 minutes fresher than the event feed inside a day that has not
-- ended. No rebuild can close that gap: it is a read-order artefact, not a
-- divergence — the same reason `assert_timeclock_pairs` excludes `current_date`
-- (an open shift is not an unpaired punch). On a CLOSED day both feeds are final
-- and the residual must be 0 up to 3dp of summation drift, which is the 0.001
-- floor: the generator rounds every quantity to 3dp and the columns are
-- NUMERIC(…,3), so a genuine disagreement is three orders of magnitude above the
-- drift (the same argument as assert_stockout_events_reconcile.sql).
--
-- WHY THE RETENTION FLOOR. Retention trims the front of each relation
-- independently, so the oldest day either side still holds can be half-retained —
-- and then it is a boundary artefact, not a disagreement. On test/107
-- (2026-11-16) the event feed still held 2026-10-16 with 6,891.9 lost units while
-- the ledger's first day was 2026-10-17: 625 pairs that say nothing about
-- correctness. `min()` over an EMPTY event feed is NULL and takes the predicate
-- with it, which is the intended verdict on a slot whose source predates the
-- feed at all. The mart is LEDGER-driven, so the ledger's own floor is already
-- the mart's grain; only the event side has to be named here.
--
-- WHAT THIS TEST CANNOT SEE. Because the mart is ledger-driven, a store-SKU-day
-- the ledger omits ENTIRELY (while the event feed holds rows for it) has no row
-- here to fail on. That is a coverage defect rather than a disagreeing day; the
-- source's FULL OUTER arm (SEMA-37) is what catches it, and nothing in this
-- project asserts ledger coverage at that grain today. This file's verdict is
-- about the days the ledger HAS, in either direction.
--
-- THE FLOOR IS NOT THE FLOOR'S DAY. Raw retention used to trim the event feed by
-- TIMESTAMP (`now() - make_interval(days => N)`, tools/apply_retention.py), not by
-- whole days, so the OLDEST day the feed still held was half-deleted by
-- construction: the ledger kept the whole day, the event feed lost its prefix.
-- The first implementation compared `demand_date >= min(event_dt)::date` and so
-- included that partial day in BOTH arms — measured on dev/106 2026-11-23, one
-- row: 2026-10-22, location fb6a1643…, product eb151b60…, ledger 17.707 lost vs
-- events 15.865, the missing event being the source's 2026-10-22 00:00 row
-- (lost 1.842) while raw's first event that day is 02:00. Source and raw agree on
-- every other event of the day, so the row is a retention boundary artefact, not
-- a divergence — and a guard that reads it as one is red every day for as long as
-- retention keeps a partial day (it always does), which is how a permanently red
-- test stops catching the next real break (t_e8dd729a's lesson).
--
-- THE PARTIAL DAY IS FIXED (t_b3ab4bc4): `apply_retention.py` now truncates its
-- cutoff to the start of the business day, so the oldest day a relation keeps is
-- kept WHOLE (`docs/RETENTION.md` §3e). The carve-out below stays anyway, for two
-- reasons that are not the same as the one it was written for: (a) the two
-- relations are trimmed INDEPENDENTLY, so their oldest days can still differ —
-- `min(event_dt)` can be later than the ledger's floor because that day simply has
-- no stockout events, not because rows were removed; and (b) a slot still holds the
-- half-days an instant-grained run left behind before the fix (dev/106 carries
-- 2026-11-05 that way; measured 1,219 `raw_pos.transactions` rows with no 00:00–02:00
-- prefix), and those age out on their own. The boundary day therefore keeps the
-- UNDER-report arm only (`is_interior` is false there): retention can DELETE event
-- rows, it cannot invent them, so "the events found more lost demand than the ledger
-- recorded" remains impossible-therefore assertable. The over-report arm — the arm
-- that catches an accumulated ledger — is asserted on every fully-retained closed
-- day.
--
-- A passing test returns 0 rows. An empty mart returns 0 rows.

with bounds as (

    -- NULL when the event feed is empty; the comparison below then yields no
    -- rows, which is the intended verdict on a slot whose source predates the
    -- feed at all.
    select min(e.event_dt)::date as event_floor
    from {{ ref('stg_inv_stockout_events') }} e

),

gapped as (

    select
        m.location_id,
        m.product_id,
        m.demand_date,
        m.requested_units,
        m.lost_units,
        m.event_lost_units,
        -- `round(event_lost_units - lost_units, 3)`, named once in the model and
        -- read once here, so the two arms below cannot drift apart on direction.
        m.ledger_vs_event_unit_gap,
        m.demand_last_updated,
        m.last_short_event_dt,
        m.demand_date > b.event_floor as is_interior
    from {{ ref('mart_lost_sales_safety_stock') }} m
    cross join bounds b
    where m.demand_date < current_date
      and m.demand_date >= b.event_floor

),

violations as (

    -- The event feed found lost demand the ledger did not record.
    select
        'ledger_under_reports' as direction,
        g.*
    from gapped g
    where g.ledger_vs_event_unit_gap > 0.001

    union all

    -- The ledger reports lost demand the event feed has no line for. This arm is
    -- the one that was unassertable while the source accumulated a re-written day
    -- (see the header); it is the arm that catches the 106 inflation. Not asserted
    -- on the retention boundary day, whose event feed is half-deleted (see the
    -- floor note above).
    select
        'ledger_over_reports' as direction,
        g.*
    from gapped g
    where g.ledger_vs_event_unit_gap < -0.001
      and g.is_interior

)

select * from violations
