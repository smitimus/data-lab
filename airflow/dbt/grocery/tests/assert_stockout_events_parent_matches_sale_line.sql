{{ config(severity='error') }}

-- A parented stockout's loss must be visible on the sale it rode.
--
-- `stg_inv_stockout_events.fulfilled_quantity` is not a separate number: the
-- generator caps the sale line at what the shelf could cover and records that
-- capped quantity on BOTH rows (models/inventory.py `flush_sales` writes the
-- sale from the same `capped_lines` that produced the stockout row). So for a
-- POS stockout, the matching `stg_pos_transaction_items` line for the same
-- (transaction, product) must carry exactly `fulfilled_quantity` units.
--
-- This is the assertion that ties the lost-sales feed back to the sales it
-- explains, and it is what catches a line-item semantics regression in either
-- direction:
--   * if `pos.transaction_items.quantity` reverted to the REQUESTED quantity
--     (the pre-t_959cd040 behaviour), the item line would exceed
--     fulfilled_quantity on every partially-fulfilled stockout — and the
--     revenue tests, which only compare sums, would still pass;
--   * if the ingest dropped or duplicated an item line, the left join finds no
--     match at all.
--
-- The join is on (transaction_id, product_id) and NOT on quantity, so a
-- mismatch is reported rather than hidden by filtering to matching rows.
--
-- ONE LINE PER PRODUCT PER TRANSACTION is the assumption behind the join, and
-- it holds because the generator builds one line per product in a basket. If a
-- basket ever held the same product twice the test would fan out and report the
-- duplicate as a mismatch — which is the correct thing to flag, but it is
-- flagged as a count difference rather than as a wrong quantity, so the
-- violation column below distinguishes the two shapes.
--
-- ONLINE ROWS ARE EXCLUDED, and that is a real limit, not a convenience.
-- `online.order_items` is loaded through a different route and its staging
-- model is `stg_online_order_items`; joining across both channels here would
-- couple this test to the online ingest's own timing. The POS half is the half
-- that carries the revenue reconciliation, and the online half is covered by
-- the same walk-away/reconcile tests. A cross-channel version is the obvious
-- follow-up once a slot actually serves both feeds.
--
-- Walk-aways (has_sale_parent = false) are excluded by the join being an inner
-- join on a non-null parent — they have no sale to check, and
-- assert_stockout_events_walk_aways_are_unparented.sql owns that case.

with stockouts as (

    select
        stockout_id,
        pos_transaction_id as transaction_id,
        product_id,
        fulfilled_quantity
    from {{ ref('stg_inv_stockout_events') }}
    where channel = 'pos'
      and pos_transaction_id is not null

),

-- The rung-up line for that product on that transaction. Aggregated to one row
-- per (transaction, product) so a basket that legitimately wrote the same
-- product twice is compared as a SUM rather than fanning the join out.
items as (

    select
        transaction_id,
        product_id,
        sum(quantity::numeric) as rung_up_quantity,
        count(*)              as line_count
    from {{ ref('stg_pos_transaction_items') }}
    group by transaction_id, product_id

)

select
    s.stockout_id,
    s.transaction_id,
    s.product_id,
    s.fulfilled_quantity,
    i.rung_up_quantity,
    i.line_count,
    case
        when i.transaction_id is null
            then 'no rung-up line for this stockout product on the parented transaction'
        else 'rung-up quantity does not equal the stockout fulfilled quantity'
    end as violation
from stockouts s
left join items i
    on  i.transaction_id = s.transaction_id
    and i.product_id      = s.product_id
where i.transaction_id is null
   or abs(i.rung_up_quantity - s.fulfilled_quantity) > 0.001