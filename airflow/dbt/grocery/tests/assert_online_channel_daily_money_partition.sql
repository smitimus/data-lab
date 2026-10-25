{{ config(severity='error', tags=['post_marts']) }}

-- The four online money columns are a PARTITION of the booked value (t_93880d32,
-- extended to four columns by t_ceea76bc).
--
-- `mart_online_channel_daily` names the money columns separately instead of one
-- because a cancelled or no-show order still carries a fully formed `total`
-- (measured on CT107 2026-10-04: 16,496 cancelled delivery orders carrying
-- $12.7M, 723 no-shows carrying $296K). Naming only the earned figure would make
-- the booked value unrecoverable from the mart, so the cancelled and no-show
-- value are carried too and the invariant is that the parts sum back to the
-- booked value.
--
-- WHY THERE IS AN `in_flight_order_value` PART (t_ceea76bc, measured 2026-10-25 on
-- a virgin reseed): the three-way version assumed every order on a mart row has
-- reached a terminal state. True for a closed day, false for the current one —
-- the 2026-10-25 grain rows carried 73 orders in `confirmed` / `picking` worth
-- $131,025.16 in no bucket at all, and this test failed on all 6 of them. The mart
-- must keep the in-progress day (a live dashboard reads it), so the day is
-- carried and the fourth bucket closes the partition on every day, open or shut.
--
-- The sum is asserted with a 1-cent-per-row tolerance rather than exact equality:
-- the columns are summed from the same `numeric(10,2)` column so they agree to
-- the cent in practice, but NUMERIC addition across the independently-aggregated
-- columns is not guaranteed exact on every platform. A cent of drift on 258 rows
-- is not a data defect; a dollar is, and this fails on that.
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
        in_flight_order_value,
        completed_revenue + cancelled_order_value
            + no_show_order_value + in_flight_order_value  as parts_sum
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