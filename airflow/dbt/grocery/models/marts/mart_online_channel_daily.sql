-- Online (e-commerce) channel volume, money and lifecycle funnel by day + store.
-- Grain: one row per (order_date, location_id, fulfillment_type)
--
-- WHY THIS MART EXISTS ALONGSIDE mart_daily_revenue
-- `mart_daily_revenue` is POS-only: it aggregates `stg_pos_transactions` and its
-- `total_revenue` IS `pos_revenue` by construction (the model selects
-- `p.pos_revenue as total_revenue`). Online orders are a separate revenue stream
-- in a separate source schema (`raw_online`), so adding them there would silently
-- redefine what every revenue chart on the POS dashboard means. This mart is the
-- home for online money instead, and the two are reconciled in
-- `reporting/DATA_DICTIONARY.md` rather than blended.
--
-- REVENUE IS NOT `sum(total)` OVER EVERY ORDER
-- A cancelled or no-show order still carries a fully formed `total` (measured on
-- CT107, 2026-10-04: 16,496 cancelled delivery orders carry $12.7M of `total`,
-- 723 no-shows $296K). `total` is the value the ORDER was placed at, not revenue
-- that was earned, so this mart separates the two explicitly:
--   * `placed_order_value`    — the booked value of every order placed that day
--   * `completed_revenue`     — the value of orders that actually completed
--   * `cancelled_order_value` / `no_show_order_value` / `in_flight_order_value`
--     — the rest, so the four sum back to the booked value and nothing is lost
--     between them.
--
-- `in_flight_order_value` IS NOT OPTIONAL (t_ceea76bc, measured 2026-10-25). The
-- partition used to be three columns, on the reading that every order on a
-- closed day has reached a terminal state. That is true of a closed day and
-- false of TODAY: on the virgin reseed the 2026-10-25 grain rows carried 73
-- orders still in `confirmed` / `picking` worth $131,025.16 that fell into none of
-- the three buckets, and `assert_online_channel_daily_money_partition` failed on
-- 6 of 6 rows for exactly that reason. A live dashboard reads this mart, so the
-- in-progress day cannot be dropped from it — it has to be *named* instead. With
-- the fourth bucket the partition is exact on every day, open or closed.
-- A reader who wants "online revenue" takes `completed_revenue`. A reader who
-- wants demand takes `placed_order_value`. Confusing the two is the single
-- easiest way to overstate this channel by ~11% (measured: cancelled + no-show
-- value over completed value), so both are named and neither is called
-- `revenue` on its own.
--
-- LIFECYCLE COLUMNS COME FROM order_events, NOT FROM status
-- `stg_online_orders.status` is only ever a terminal value ('completed',
-- 'cancelled', 'no_show') or an in-flight one, so it cannot express "how far did
-- orders get". The funnel stage columns are event-presence flags pivoted per
-- order, which is why this mart needs `stg_online_order_events` at all.
--
-- Channel-specific stages are expected to be zero, not NULL: `ready_for_pickup`
-- and `picked_up` only ever fire for pickup, `out_for_delivery` /
-- `driver_assigned` / `delivered` only for delivery. Summing them per channel
-- gives a clean per-channel funnel.

with orders as (
    select * from {{ ref('stg_online_orders') }}
),

items as (
    select
        order_id,
        count(*)        as line_count,
        sum(quantity)   as units
    from {{ ref('stg_online_order_items') }}
    group by order_id
),

-- One row per order: which lifecycle stages this order actually reached. Pivot
-- with `max(case ...)` rather than a self-join so the 2.67M-row event stream is
-- scanned once instead of once per stage.
events as (
    select
        order_id,
        max(case when event_type = 'confirmed'          then 1 else 0 end) as reached_confirmed,
        max(case when event_type = 'picking_started'    then 1 else 0 end) as reached_picking,
        max(case when event_type = 'ready_for_pickup'   then 1 else 0 end) as reached_ready,
        max(case when event_type = 'out_for_delivery'   then 1 else 0 end) as reached_out_for_delivery,
        max(case when event_type = 'driver_assigned'    then 1 else 0 end) as reached_driver_assigned,
        max(case when event_type = 'picked_up'          then 1 else 0 end) as reached_picked_up,
        max(case when event_type = 'delivered'          then 1 else 0 end) as reached_delivered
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

joined as (
    select
        o.order_date,
        o.location_id,
        o.fulfillment_type,
        l.location_name,
        l.city,
        l.state,
        l.location_type,
        o.status,
        o.subtotal,
        o.service_fee,
        o.tax,
        o.total,
        o.member_id,
        o.is_completed,
        o.is_cancelled,
        o.is_no_show,
        coalesce(i.line_count, 0) as line_count,
        coalesce(i.units, 0)      as units,
        coalesce(e.reached_confirmed, 0)         as reached_confirmed,
        coalesce(e.reached_picking, 0)           as reached_picking,
        coalesce(e.reached_ready, 0)             as reached_ready,
        coalesce(e.reached_out_for_delivery, 0)  as reached_out_for_delivery,
        coalesce(e.reached_driver_assigned, 0)   as reached_driver_assigned,
        coalesce(e.reached_picked_up, 0)         as reached_picked_up,
        coalesce(e.reached_delivered, 0)         as reached_delivered
    from orders o
    left join items i on i.order_id = o.order_id
    left join events e on e.order_id = o.order_id
    left join locations l on l.location_id = o.location_id
)

select
    order_date,
    location_id,
    location_name,
    city,
    state,
    location_type,
    fulfillment_type,

    -- ── Volume and outcome ────────────────────────────────────────────────
    count(*)                                                     as orders_placed,
    count(*) filter (where is_completed)                         as orders_completed,
    count(*) filter (where is_cancelled)                         as orders_cancelled,
    count(*) filter (where is_no_show)                           as orders_no_show,
    -- Orders with no terminal outcome YET: placed / confirmed / picking / … .
    -- On a closed day this is 0; on today's grain row it is the orders the
    -- partition below would otherwise lose. See the header.
    count(*) filter (where not is_completed
                       and not is_cancelled
                       and not is_no_show)                       as orders_in_flight,
    round(100.0 * count(*) filter (where is_completed) / count(*), 2) as completion_rate_pct,
    round(100.0 * count(*) filter (where is_cancelled) / count(*), 2) as cancellation_rate_pct,
    round(100.0 * count(*) filter (where is_no_show)   / count(*), 2) as no_show_rate_pct,

    -- ── Lifecycle funnel (event-derived; zero for the other channel) ──────
    -- The `reached_*` flags are coalesced to 0 in the `joined` CTE above, so these
    -- sums are never NULL: a sum over a non-empty group of non-null ints. The
    -- channel-specific stages below are therefore a STRUCTURAL 0 (0 of 258 rows
    -- carry `ready_for_pickup` on the delivery channel), not a missing value.
    sum(reached_confirmed)                                        as orders_confirmed,
    sum(reached_picking)                                          as orders_picking,
    sum(reached_ready)                                            as orders_ready,
    sum(reached_out_for_delivery)                                 as orders_out_for_delivery,
    sum(reached_driver_assigned)                                  as orders_driver_assigned,
    sum(reached_picked_up)                                        as orders_picked_up,
    sum(reached_delivered)                                        as orders_delivered,

    -- ── Money: booked vs earned ─────────────────────────────────────────
    -- COALESCE IS LOAD-BEARING ON EVERY FILTERED SUM. An aggregate FILTER
    -- clause with no matching row returns NULL, not 0: a day with no
    -- cancellations (measured: 7 of 258 rows) and a day with no no-shows (159 of
    -- 258) would both report NULL, and `sum(no_show_order_value)` up the stack
    -- would then be NULL instead of 0 — a consumer summing this column across
    -- days silently loses every row, and a reader cannot tell "no no-shows" from
    -- "not measured". The unfiltered sums need no coalesce (a grain row always has
    -- at least one order), so only the filtered ones are wrapped.
    sum(total)                                                    as placed_order_value,
    coalesce(sum(total) filter (where is_completed), 0)           as completed_revenue,
    coalesce(sum(total) filter (where is_cancelled), 0)           as cancelled_order_value,
    coalesce(sum(total) filter (where is_no_show), 0)             as no_show_order_value,
    -- The fourth bucket of the booked value (see the header). COALESCEd for the
    -- same reason as its siblings: on a closed day the filtered sum is NULL, and
    -- a consumer summing this column across days would silently lose rows.
    coalesce(sum(total) filter (where not is_completed
                                  and not is_cancelled
                                  and not is_no_show), 0)         as in_flight_order_value,
    coalesce(sum(subtotal) filter (where is_completed), 0)        as completed_subtotal,
    coalesce(sum(service_fee) filter (where is_completed), 0)     as completed_service_fee,
    coalesce(sum(tax) filter (where is_completed), 0)             as completed_tax,
    round(avg(total) filter (where is_completed), 2)              as avg_completed_order_value,

    -- ── Basket, on completed orders only (a cancelled basket was never filled)
    coalesce(sum(units) filter (where is_completed), 0)           as completed_units,
    coalesce(sum(line_count) filter (where is_completed), 0)      as completed_order_lines,

    -- ── Membership mix on completed orders ──────────────────────────────
    -- count() returns 0 (never NULL) for an empty filter, so these need no
    -- coalesce; stated here so the two idioms above do not read as an oversight.
    count(*) filter (where is_completed and member_id is not null) as member_completed_orders,
    count(*) filter (where is_completed and member_id is null)     as guest_completed_orders

from joined
group by order_date, location_id, location_name, city, state, location_type, fulfillment_type
order by order_date desc, location_id, fulfillment_type