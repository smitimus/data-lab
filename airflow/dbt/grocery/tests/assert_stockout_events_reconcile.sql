{{ config(severity='error') }}

-- Every stockout row splits to the request: requested = fulfilled + lost.
--
-- The source enforces this with a CHECK constraint
-- (`stockout_quantities_balance`, generator schema.sql), so a violation here
-- means the EDW is not mirroring the source — a cast that lost precision, a
-- truncated column, or a load that assembled the row from the wrong page. This
-- is the dbt side owning the same invariant, because the source's CHECK cannot
-- speak for what reached the EDW.
--
-- Tolerance: 0.001, NOT 0.01. The generator rounds every quantity to 3dp
-- (`round(..., 3)` in models/inventory.py) and the columns are NUMERIC(8,3), so
-- the three values agree exactly at that scale and the residual is exactly
-- zero. A cent-scale tolerance borrowed from the money asserts would hide a
-- real rounding defect behind a rounding error three orders of magnitude larger
-- than the data's own precision.
--
-- Also returned, because a reconciling row can still be wrong in ways the
-- subtraction cannot see: a row that is not a stockout at all (lost = 0, which
-- the source CHECK forbids but an EDW row could carry if the cast were wrong),
-- and a row whose lost_value does not price its own lost_quantity.
--
-- Empty model -> zero rows -> pass. That is the intended behaviour on a slot
-- whose source predates t_959cd040 (the model degrades to an empty set; see
-- stg_inv_stockout_events.sql).

select
    stockout_id,
    channel,
    product_id,
    location_id,
    requested_quantity,
    fulfilled_quantity,
    lost_quantity,
    round((fulfilled_quantity + lost_quantity) - requested_quantity, 6) as split_residual,
    unit_price,
    lost_value,
    round(lost_value - (lost_quantity * unit_price), 2)                 as value_residual
from {{ ref('stg_inv_stockout_events') }}
where abs((fulfilled_quantity + lost_quantity) - requested_quantity) > 0.001
   or lost_quantity <= 0
   or abs(lost_value - (lost_quantity * unit_price)) > 0.01