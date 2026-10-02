{{ config(severity='error') }}

-- A walk-away has NO sale parent, and that is correct.
--
-- This test exists to stop the most likely wrong repair of this feed. When
-- `stg_inv_stockout_events` lands with a `relationships` test on
-- pos_transaction_id / online_order_id, the reflex reading of the nullable
-- parent is "these are orphans, add a not_null, or left-join them away". Both
-- would destroy the signal this table was built to carry.
--
-- The generator's own reason (models/inventory.py, `flush_sales`): a line the
-- shelf could not cover AT ALL is granted 0, and the channel drops it from the
-- basket because `pos.transaction_items` carries CHECK (quantity > 0) — an
-- empty basket is unwritable. So no sale row exists to point at. The generator
-- therefore records the loss with a NULL parent
-- (`parent = parent if parent in fulfilled_parents else None`), and its schema
-- comment says it outright: "the walk-away is exactly the signal a safety-stock
-- analyst wants: the basket was abandoned because the shelf was empty."
--
-- So the invariant is the two-sided one:
--   * parentless  -> fulfilled_quantity is 0 (nothing was rung up, so there is
--                    nothing to have rung up), and the row is a genuine
--                    walk-away;
--   * parented    -> fulfilled_quantity > 0, because a parented row means a sale
--                    WAS written and `transaction_items` refuses quantity <= 0.
--
-- A parented row with fulfilled_quantity = 0 is the contradiction that would
-- mean "we wrote a sale line of zero units", which the source CHECK forbids.
--
-- The card for this feed named the trap precisely — these rows must NOT be
-- treated as orphans — so this test is the artifact that keeps the next reader
-- from "fixing" them.
--
-- Empty model -> zero rows -> pass (see stg_inv_stockout_events.sql).

select
    stockout_id,
    channel,
    product_id,
    location_id,
    parent_id,
    has_sale_parent,
    requested_quantity,
    fulfilled_quantity,
    lost_quantity,
    case
        when not has_sale_parent and fulfilled_quantity <> 0
            then 'walk-away claims a fulfilled quantity but has no sale'
        when has_sale_parent and fulfilled_quantity <= 0
            then 'parented to a written sale but fulfilled nothing (quantity > 0 is CHECKed upstream)'
    end as violation
from {{ ref('stg_inv_stockout_events') }}
where (not has_sale_parent and fulfilled_quantity <> 0)
   or (has_sale_parent and fulfilled_quantity <= 0)