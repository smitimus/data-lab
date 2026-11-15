{{ config(severity='error') }}

-- Online order completion CEILING — the other half of the clock band (t_03d5ae59,
-- promoted from `warn` to `error` by t_dd1ed0d8)
--
-- `assert_online_orders_reconcile` (arm 5) proves `completed_dt >= placed_dt`.
-- On its own that is a half-band, and the missing half was not hypothetical: on
-- test/107 the raw layer held 56 completed orders more than 24 h after they were
-- placed and 20 more than 48 h after (worst 37 days 02:00), every one of them
-- passing a `>=` check. They were the first row of
-- `mart_online_fulfillment`'s two red duration bounds — `avg_hours_to_fulfil`
-- 459–890 h and `avg_minutes_late` 27k–53k on six grain rows — because a
-- completion that far out is a nonsense duration, not a slow delivery.
--
-- THE MECHANISM: `completed_dt` is the pass clock (the instant the lifecycle
-- pass advanced the row), so when the generator's timeline had a hole — 10-12…11-14
-- were never generated on that slot — the first pass to see the row again stamped
-- *that* instant. Same defect as the negative direction (verisim t_c9ea180f),
-- opposite sign; fixed at the source by verisim t_e1278564.
--
-- WHAT THIS GUARDS NOW, AND WHY IT IS `error`
-- The source owns both edges of the band: `online.max_fulfillment_hours` (24 h)
-- bounds `[placed_dt, placed_dt + 24 h]`, a pass that lands past the window
-- derives every instant it writes for that order from the order itself,
-- `migrations/006_online_order_ceiling.sql` repaired the rows the earlier images
-- wrote (60 orders on test/107, whose completions now sit exactly on the 24 h
-- boundary), and TIME-05 asserts the same band in the generator's integrity
-- sweep. So a row outside the band from here on is a regressed source or a slot
-- still running an image older than 006 — neither is data a duration mart may
-- publish. That is an `error`, not a warning: it was `warn` only while the source
-- produced the shape and a permanently red critical test would have stopped
-- catching the next, real violation.
--
-- This is the same invariant the loader carries (`RAW_ROW_CLOCK_ORDER` /
-- `_assert_row_clock_order` in `grocery_ingest_api.py`), which fails the load and
-- names the offending rows in the task log of the run that wrote them. This test
-- is the EDW-side measure at rest, over every row staging can see.
--
-- THE CEILING, AND WHY IT IS 24 HOURS STRICTLY GREATER THAN
-- The promise geometry is fixed: `pickup_window_start` is placed + 2 h,
-- `pickup_window_end` + 2 h more, and a delivery's `promised_delivery_dt` is the
-- window start + 2 or 4 h — so a legal completion lands 1.75–6 h after
-- placement, plus however long the next pass takes to see it. Measured maxima on
-- a contiguous timeline: 12.0 h on dev/106 (5,986 completions, 10-16…11-15) and
-- 17.0 h on verisim's contiguous 10-day probe. 24 h is 4× the promise ceiling
-- and still above any contiguous-run observation, so it fires on a jumped clock
-- and not on a slow day.
--
-- The comparison is `>` and must stay strict: the source's repair
-- (`migrations/006_online_order_ceiling.sql`, verified on test/107) clamps a
-- jumped completion to EXACTLY `placed_dt + interval '24 hours'` — 60 orders
-- landed on that boundary, and `max(completed_dt - placed_dt) = 1 day` in both
-- layers afterwards. `>=` would turn the repair itself into 60 violations.
-- Raise the ceiling with the var, not by editing the literal:
-- `dbt test --vars '{online_order_max_fulfillment_hours: 36}'`. The var's default
-- and the source's `online.max_fulfillment_hours` are one promise read three
-- times (here, in `grocery_ingest_api.ONLINE_ORDER_MAX_FULFILLMENT_HOURS` and in
-- verisim's config); raise all three together.
{% set ceiling_hours = var('online_order_max_fulfillment_hours', 24) %}

select
    o.order_id,
    o.fulfillment_type,
    o.status,
    o.placed_dt,
    o.completed_dt,
    round(extract(epoch from (o.completed_dt - o.placed_dt)) / 3600.0, 3) as hours_to_complete
from {{ ref('stg_online_orders') }} o
where o.completed_dt is not null
  and o.placed_dt is not null
  and o.completed_dt > o.placed_dt + interval '{{ ceiling_hours }} hours'
order by hours_to_complete desc
