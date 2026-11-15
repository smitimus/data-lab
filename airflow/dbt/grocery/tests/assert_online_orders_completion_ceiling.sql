{{ config(severity='warn') }}

-- Online order completion CEILING — the other half of the clock band (t_03d5ae59)
--
-- `assert_online_orders_reconcile` (arm 5) proves `completed_dt >= placed_dt`.
-- On its own that is a half-band, and the missing half is not hypothetical: on
-- test/107 the raw layer holds 56 completed orders more than 24 h after they
-- were placed and 20 more than 48 h after (worst 37 days 02:00), every one of
-- them passing a `>=` check. They are the first row of
-- `mart_online_fulfillment`'s two red duration bounds — `avg_hours_to_fulfil`
-- 459–890 h and `avg_minutes_late` 27k–53k on six grain rows — because a
-- completion that far out is a nonsense duration, not a slow delivery.
--
-- THE MECHANISM: `completed_dt` is the pass clock (the instant the lifecycle
-- pass advanced the row), so when the generator's timeline has a hole — 10-12…11-14
-- were never generated on that slot — the first pass to see the row again stamps
-- *that* instant. Same defect as the negative direction (verisim t_c9ea180f),
-- opposite sign, and carded to the source as t_e1278564.
--
-- WHY WARN: the source still produces this shape, so an `error` here would be a
-- permanently red critical test — which is how a suite stops catching the next,
-- real violation. Severity is `warn` until the source clamps the completion to
-- `placed_dt + online.max_fulfillment_hours`; the promotion to `error` is the
-- last step of t_e1278564. The number stays visible either way: dbt prints the
-- WARN with this test's row count on every run.
--
-- THE CEILING, AND WHY IT IS 24 HOURS
-- The promise geometry is fixed: `pickup_window_start` is placed + 2 h,
-- `pickup_window_end` + 2 h more, and a delivery's `promised_delivery_dt` is the
-- window start + 2 or 4 h — so a legal completion lands 1.75–6 h after
-- placement, plus however long the next pass takes to see it. Measured maxima on
-- a contiguous timeline: 12.0 h on dev/106 (5,986 completions, 10-16…11-15) and
-- 17.0 h on verisim's contiguous 10-day probe. 24 h is 4× the promise ceiling
-- and still above any contiguous-run observation, so it fires on a jumped clock
-- and not on a slow day. Raise it with the var, not by editing the literal:
-- `dbt test --vars '{online_order_max_fulfillment_hours: 36}'`.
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
