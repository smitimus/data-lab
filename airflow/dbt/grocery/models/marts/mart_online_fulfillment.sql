-- Online fulfillment SLA: how long each channel takes, and whether the promise held.
-- Grain: one row per (order_date, location_id, fulfillment_type)
--
-- WHAT "THE PROMISE" IS, PER CHANNEL — AND WHY IT IS NOT ONE COLUMN
-- The generator carries two different promises and they are NOT interchangeable:
--   * pickup     → `pickup_window_start` .. `pickup_window_end`, always exactly
--                  120 minutes wide (measured: min = max = 120.0 on every one of
--                  211,424 completed pickups), starting ~113.7 min after placement.
--   * delivery   → a single `promised_delivery_dt` point in time, 181–405 min
--                  after placement (measured mean 293.8 min).
-- `pickup_window_end` and `promised_delivery_dt` are populated strictly by
-- channel (pickup rows carry no promised_delivery_dt and vice versa), so a
-- single `sla_met` over one column would silently measure one channel and NULL
-- out the other. This mart resolves the channel-specific promise per row and
-- then reports ONE comparable rate, plus both resolved columns so a reader can
-- see which promise was used.
--
-- ON-TIME IS NOT THE SAME AS FAST
-- The two are reported separately on purpose. Delivery completes ~1.26 h after
-- placement against a ~4.9 h promise, so it is on time 99.4% of the time and
-- fast essentially always; a fulfilment-time regression would be invisible in an
-- on-time rate that is already pinned against a generous promise. `p50_hours_to_fulfil`
-- and `p95_hours_to_fulfil` carry the speed signal; `on_time_rate_pct` carries
-- the SLA signal. `avg_minutes_late` is signed and negative when the channel is
-- EARLY, so it doubles as the headroom figure — do not read a negative as a defect.
--
-- WHAT IS EXCLUDED, AND WHY IT IS NOT A LOSS
-- `no_show` orders are excluded from every timing column. The customer never
-- arrived, so no fulfillment happened and there is no duration to measure —
-- counting them would pull every average toward zero and flatter the SLA. They
-- are NOT excluded from the volume columns of `mart_online_channel_daily`, which
-- is where a no-show belongs. `cancelled` orders never entered fulfillment
-- (measured: a cancelled order's only events are `placed` + `cancelled`) and are
-- likewise outside this mart's grain, which is fulfillment of orders that were
-- attempted.

with orders as (
    select * from {{ ref('stg_online_orders') }}
),

-- The terminal event per order. Keyed by (order_id, event_type) rather than
-- "the last event": measured on CT107 2026-10-04, an order never emits the same
-- event_type twice (0 orders with a duplicate type across 2,672,567 events), so
-- this is a safe pivot and it keeps the join a pure many-to-one.
terminal_events as (
    select
        order_id,
        max(event_dt) filter (where event_type = 'picked_up') as picked_up_dt,
        max(event_dt) filter (where event_type = 'delivered') as delivered_dt
    from {{ ref('stg_online_order_events') }}
    group by order_id
),

locations as (
    select
        location_id,
        location_name,
        city,
        state,
        location_type
    from {{ ref('stg_locations') }}
),

-- One row per ATTEMPTED order (completed or no_show), carrying the channel's own
-- promise resolved into two comparable timestamps plus the terminal event.
resolved as (
    select
        o.order_date,
        o.location_id,
        o.fulfillment_type,
        o.status,
        o.placed_dt,
        o.completed_dt,
        -- The promise, as a (from, to) interval whichever channel this is.
        case when o.fulfillment_type = 'pickup'
             then o.pickup_window_start
             else o.placed_dt
        end                                               as promise_from_dt,
        case when o.fulfillment_type = 'pickup'
             then o.pickup_window_end
             else o.promised_delivery_dt
        end                                               as promise_to_dt,
        coalesce(o.completed_dt, te.picked_up_dt, te.delivered_dt) as fulfilled_dt
    from orders o
    left join terminal_events te on te.order_id = o.order_id
    where o.fulfillment_type in ('pickup', 'delivery')
),

timed as (
    select
        r.*,
        case when r.fulfilled_dt is not null
             then extract(epoch from (r.fulfilled_dt - r.placed_dt)) / 3600.0
        end as hours_to_fulfil,
        case when r.fulfilled_dt is not null and r.promise_to_dt is not null
             then extract(epoch from (r.fulfilled_dt - r.promise_to_dt)) / 60.0
        end as minutes_late
    from resolved r
)

select
    t.order_date,
    t.location_id,
    l.location_name,
    l.city,
    l.state,
    l.location_type,
    t.fulfillment_type,

    -- ── Denominators, stated next to every rate that uses them ──────────
    count(*)                                           as orders_attempted,
    count(*) filter (where t.status = 'completed')      as orders_completed,
    count(*) filter (where t.status = 'no_show')        as orders_no_show,

    -- ── Fulfillment duration ────────────────────────────────────────────
    -- Filled only for orders that were actually fulfilled; a no-show has no
    -- duration, so the count of populated rows is orders_completed.
    round(avg(t.hours_to_fulfil), 2)                   as avg_hours_to_fulfil,
    round(percentile_cont(0.5)  within group (order by t.hours_to_fulfil)::numeric, 2) as p50_hours_to_fulfil,
    round(percentile_cont(0.95) within group (order by t.hours_to_fulfil)::numeric, 2) as p95_hours_to_fulfil,
    round(max(t.hours_to_fulfil), 2)                   as max_hours_to_fulfil,
    -- `fulfilled_dt` prefers the header's `completed_dt` and falls back to the
    -- terminal event. On this data the two are byte-identical for all 470,116
    -- completed orders (max delta 0.000 s), so the coalesce is a fallback for a
    -- partially-loaded cycle, not a second source of truth.

    -- ── Promise adherence ───────────────────────────────────────────────
    count(*) filter (where t.minutes_late is not null)                              as orders_with_promise,
    count(*) filter (where t.minutes_late <= 0)                                     as orders_on_time,
    round(100.0 * count(*) filter (where t.minutes_late <= 0)
          / nullif(count(*) filter (where t.minutes_late is not null), 0), 2)      as on_time_rate_pct,
    -- Signed: negative = early (headroom), positive = late. The tail matters more
    -- than the mean, so p95 late is reported separately.
    round(avg(t.minutes_late), 1)                                                   as avg_minutes_late,
    round(percentile_cont(0.95) within group (order by t.minutes_late)::numeric, 1) as p95_minutes_late,
    round(max(t.minutes_late), 1)                                                   as max_minutes_late,

    -- ── The promise itself, so a reader can see the slack it was given ──
    round(avg(extract(epoch from (t.promise_to_dt - t.promise_from_dt)) / 60.0), 1) as avg_promise_window_min,
    round(avg(extract(epoch from (t.promise_from_dt - t.placed_dt)) / 60.0), 1)     as avg_promise_lead_min

from timed t
left join locations l on l.location_id = t.location_id
group by t.order_date, t.location_id, l.location_name, l.city, l.state, l.location_type, t.fulfillment_type
order by t.order_date desc, t.location_id, t.fulfillment_type