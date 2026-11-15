{{ config(severity='error') }}

-- Online order reconciliation (t_24fae529)
-- Invariants proven by the generator, guarded here for schema drift:
--   1. total == subtotal + service_fee + tax (± 1 cent)
--   2. delivery orders carry the service fee; pickup orders carry none
--   3. completed_dt is set iff status = 'completed' (no_show/cancelled keep NULL)
--   4. completed orders have a final lifecycle event (picked_up or delivered)
--   5. completed_dt is a CLOCK and cannot precede placed_dt (t_03d5ae59)
-- Returns offending order_ids; a passing test returns 0 rows.
--
-- WHY 5 IS AN EDW ASSERTION AND NOT JUST A SOURCE CONSTRAINT
-- The source enforces it three ways now (verisim t_c9ea180f: the lifecycle pass
-- refuses rows its own clock has not reached, completion is gated forward by the
-- promise, and `CHECK online_orders_completed_after_placed` makes the database
-- reject it). Raw cannot: `_ensure_table` builds every landzone column as TEXT
-- straight from the API JSON, so `raw_online.orders` carries no constraint at
-- all, and a source that regresses — or a raw row the source has since repaired
-- past the ingest watermark — lands here silently. It did: 988 of 510,405
-- completed orders on dev, worst -20 h 46 m, and 2 of them had reached
-- `raw_online.orders` on each slot before the fix.
--
-- `completed_dt` is the pass clock, not a sampled duration, so a row in this
-- direction is not a rounding artefact: it makes every duration, SLA and on-time
-- metric built on it read negative (`mart_online_fulfillment.avg_hours_to_fulfil`
-- / `avg_minutes_late`, `GET /grocery/online/summary`'s `avg_fulfillment_hours`).
--
-- This arm is the LOWER bound only, at `error`. The upper bound
-- (`completed_dt <= placed_dt + N hours`) is asserted at `error` too, by
-- `assert_online_orders_completion_ceiling.sql` (var
-- `online_order_max_fulfillment_hours`): the source now clamps the pass clock
-- inside the order's own lifecycle window (verisim t_e1278564, plus the 006 boot
-- migration that repaired the rows the earlier images wrote), and the loader
-- measures the same band in `RAW_ROW_CLOCK_ORDER`.

with final_events as (
    select order_id
    from {{ ref('stg_online_order_events') }}
    where event_type in ('picked_up', 'delivered')
    group by order_id
)

select o.order_id, 'total_mismatch' as failure_mode
from {{ ref('stg_online_orders') }} o
where abs(o.total - (o.subtotal + o.service_fee + o.tax)) > 0.01

union all

select o.order_id, 'fee_rule_violated'
from {{ ref('stg_online_orders') }} o
where (o.fulfillment_type = 'delivery' and o.service_fee = 0)
   or (o.fulfillment_type = 'pickup' and o.service_fee <> 0)

union all

select o.order_id, 'completion_dt_inconsistent'
from {{ ref('stg_online_orders') }} o
where (o.status = 'completed' and o.completed_dt is null)
   or (o.status <> 'completed' and o.completed_dt is not null)

union all

select o.order_id, 'completed_without_final_event'
from {{ ref('stg_online_orders') }} o
left join final_events fe on fe.order_id = o.order_id
where o.status = 'completed'
  and fe.order_id is null

union all

-- 5. completed_dt is a clock: never before the order was placed.
--    `is not null` rather than `status = 'completed'` on purpose — the two are
--    equivalent on legal data (arm 3 owns that pairing), and this arm must keep
--    asking the clock question even if the status/pairing arm ever regresses.
select o.order_id, 'completed_before_placed'
from {{ ref('stg_online_orders') }} o
where o.completed_dt is not null
  and o.placed_dt is not null
  and o.completed_dt < o.placed_dt
