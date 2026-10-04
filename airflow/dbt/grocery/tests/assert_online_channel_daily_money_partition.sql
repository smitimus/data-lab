{{ config(severity='error', tags=['post_marts']) }}

-- The three online money columns are a PARTITION of the booked value (t_93880d32).
--
-- `mart_online_channel_daily` names three money columns instead of one because a
-- cancelled or no-show order still carries a fully formed `total` (measured on
-- CT107 2026-10-04: 16,496 cancelled delivery orders carrying $12.7M, 723 no-shows
-- carrying $296K). Naming only the earned figure would make the booked value
-- unrecoverable from the mart, so the cancelled and no-show value are carried too
-- and the invariant is that the three sum back to the booked value.
--
-- The sum is asserted with a 1-cent-per-row tolerance rather than exact equality:
-- the columns are summed from the same `numeric(10,2)` column so they agree to the
-- cent in practice, but NUMERIC addition across three independently-aggregated
-- numeric columns is not guaranteed exact on every platform. A cent of drift on
-- 258 rows is not a data defect; a dollar is, and this fails on that.
--
-- Returns rows on failure. A passing test returns 0 rows.

with totals as (
    select
        order_date,
        location_id,
        fulfillment_type,
        placed_order_value,
        completed_revenue,
        cancelled_order_value,
        no_show_order_value,
        completed_revenue + cancelled_order_value + no_show_order_value as parts_sum
    from {{ ref('mart_online_channel_daily') }}
)

select
    order_date,
    location_id,
    fulfillment_type,
    placed_order_value,
    parts_sum,
    placed_order_value - parts_sum as gap
from totals
where abs(placed_order_value - parts_sum) > 0.01