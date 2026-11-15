-- Supply chain KPIs: fill rate, short rate, on-time rate by warehouse / store / day.
-- Grain: one row per (report_date, warehouse_location_id, store_location_id).
--
-- Inputs from int_fulfillment_enriched (data-lab#29). No SLA/on-time flag exists in
-- source, so on_time is derived as arrived_at::date <= requested_delivery_dt.
--
-- `fulfilled_count` counts orders the WAREHOUSE finished — fulfillment.orders.status
-- at or past 'packed' — and `delivered_count` counts orders whose LOAD arrived. They
-- are deliberately not the same number: an order can be picked, packed and waiting
-- for a truck (fulfilled, not delivered), and the gap between the two columns is the
-- warehouse-to-store lag this mart reports on. This matches the definition of
-- "fulfilled" mart_delivery_performance already uses (a non-NULL hours_to_fulfill).
--
-- Both used to be wrong in the same way (t_c4ac3a3a): fulfilled_count filtered
-- `fulfillment_status = 'completed'`, a value the source CHECK has never accepted and
-- the generator has never written, so it published 0 on every row of every day —
-- measured on dev/106: 0 of 16,658. The terminal state is 'delivered'; the states
-- after the pick completes are picked/packed/loaded/shipped/delivered.
--
-- Source: int_fulfillment_enriched (data-lab#29).

{{
    config(
        materialized='table'
    )
}}

with enriched as (
    select * from {{ ref('int_fulfillment_enriched') }}
),

agg as (
    select
        order_date                          as report_date,
        warehouse_location_id,
        store_location_id,
        count(*)                                                   as order_count,
        count(*) filter (where fulfillment_status in ('picked', 'packed', 'loaded',
                                                      'shipped', 'delivered'))
                                                                    as fulfilled_count,
        count(*) filter (where load_status = 'delivered')           as delivered_count,
        count(*) filter (where on_time)                             as on_time_count,
        sum(coalesce(pick_qty_requested, 0))                        as total_qty_requested,
        sum(coalesce(pick_qty_picked, 0))                           as total_qty_picked,
        sum(coalesce(total_shorted_qty, 0))                         as total_shorted_qty
    from enriched
    group by order_date, warehouse_location_id, store_location_id
)

select
    report_date,
    warehouse_location_id,
    store_location_id,
    order_count,
    fulfilled_count,
    delivered_count,
    on_time_count,
    total_qty_requested,
    total_qty_picked,
    total_shorted_qty,
    round(coalesce(total_qty_picked, 0)::numeric
        / nullif(total_qty_requested, 0) * 100, 2)                 as fill_rate_pct,
    round(coalesce(total_shorted_qty, 0)::numeric
        / nullif(total_qty_requested, 0) * 100, 2)                 as short_rate_pct,
    round(on_time_count::numeric / nullif(delivered_count, 0) * 100, 2) as on_time_rate_pct
from agg
order by report_date desc, warehouse_location_id, store_location_id
