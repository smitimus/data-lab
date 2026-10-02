\set ON_ERROR_STOP on
-- Which of the card's item-4 claims actually hold, measured on the test slot's
-- PRE-change EDW. The point is to separate the assertions that will NOT move
-- (revenue per unit is unchanged) from the ones that WILL (units sold, cover).

\echo '=== A. revenue per unit: does line_total depend on quantity at all? ==='
-- If quantity is the ONLY difference between "rung up" and "requested", then
-- revenue per unit is identical and every revenue assertion survives the change.
select
    count(*)                                              as lines,
    count(*) filter (where abs(line_total - ((unit_price - coalesce(discount,0)) * quantity)) > 0.01)
                                                        as line_total_formula_violations,
    round(sum(line_total)::numeric, 2)                    as total_line_revenue,
    round(sum(unit_price * quantity)::numeric, 2)         as total_gross
from staging.stg_pos_transaction_items;

\echo '=== B. transaction header vs line items: revenue reconciles today ==='
-- This is the assertion that must NOT move under the quantity semantics change:
-- header total is built from the line items, so if the lines shrink, so does the
-- header, and the two still agree.
with lines as (
    select transaction_id, sum(line_total) as line_sum
    from staging.stg_pos_transaction_items group by transaction_id
)
select
    count(*)                                                as txns,
    round(sum(t.total - l.line_sum)::numeric, 2)            as total_minus_lines,
    count(*) filter (where abs(t.total - l.line_sum) > 1.00) as off_by_over_a_dollar
from staging.stg_pos_transactions t
join lines l on l.transaction_id = t.transaction_id;

\echo '=== C. the volatility assertions that WILL move (units sold) ==='
-- mart_daily_revenue.units_sold is a SUM of quantity. Baskets get shorter, so
-- this number falls with no error anywhere. Recorded so the drop is not read as
-- a demand collapse.
select
    round(sum(units_sold)::numeric, 1)          as total_units_sold,
    round(avg(units_sold)::numeric, 2)          as avg_units_sold_per_day,
    count(*)                                     as days
from mart.mart_daily_revenue;

\echo '=== D. int_inventory_daily_snapshot: unexplained_variance depends on sales_units ==='
-- variance = prior_qoh - qoh + receipts - sales_units + shrinkage. A shorter
-- basket lowers sales_units, so the residual moves even though nothing physical
-- changed. Quantified here.
select
    round(avg(abs(unexplained_variance))::numeric, 2) as avg_abs_variance,
    round(percentile_cont(0.95) within group (order by abs(unexplained_variance))::numeric, 2)
                                                       as p95_abs_variance,
    count(*) filter (where abs(unexplained_variance) > 0.5) as rows_over_half_unit
from intermediate.int_inventory_daily_snapshot;

\echo '=== E. the walk-away shape the new tests must accept ==='
-- On pre-change data there is no stockout table, so this is the negative
-- control: today every sale line has a parent transaction, and a future
-- stockout row with fulfilled_quantity = 0 will have none. Confirms the
-- CHECK (quantity > 0) claim that the walk-away test rests on.
select
    min(quantity::numeric) as min_line_quantity,
    count(*) filter (where quantity::numeric <= 0) as lines_at_or_below_zero
from staging.stg_pos_transaction_items;