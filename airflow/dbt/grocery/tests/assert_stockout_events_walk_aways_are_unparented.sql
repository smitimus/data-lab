{{ config(severity='error') }}

-- A walk-away has NO sale parent, and that is correct.
--
-- (Rewritten 2026-10-25, t_ceea76bc. The previous version also asserted the
-- converse — `has_sale_parent => fulfilled_quantity > 0` — and that half was
-- never true of this feed: it fired on 175,536 rows of a virgin reseed, of which
-- 175,536 were legitimate. See "WHAT THE SOURCE ACTUALLY DOES" below.)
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
-- therefore records the loss with a NULL parent, and its schema comment says it
-- outright: "the walk-away is exactly the signal a safety-stock analyst wants:
-- the basket was abandoned because the shelf was empty."
--
-- WHAT THE SOURCE ACTUALLY DOES (measured on CT107, 2026-10-25, virgin reseed
-- at Gitea main be75551; verified identical in `inv.stockout_events` on the
-- source database, so this is the generator's semantics and not an ingest
-- artefact):
--
--     unparented, fulfilled = 0, lost = requested      6,279 rows   <- walk-away
--     parented,   fulfilled = 0, lost = requested  175,536 rows
--     parented,   fulfilled > 0                      2,443 rows
--
-- The 175,536 parented-at-zero rows are NOT contradictions. A basket survives
-- if ANY of its lines could be covered, so the parent transaction exists and is
-- written — while this particular product's line was dropped and written only
-- as a stockout row. At basket grain the feed cannot say "which line", because
-- the parent is the transaction: that is the grain gap verisim t_09e8b318 adds
-- `pos_transaction_item_id` / `online_order_item_id` for, and the pinned source
-- image does not serve those columns yet (t_ceea76bc measured this).
--
-- So the invariant is the one the grain supports: a WALK-AWAY (no parent) lost
-- everything it asked for and fulfilled nothing. A parented row may fulfil zero.
-- The pairing that a parented row's fulfil count must agree with its sale line
-- is asserted — at basket grain — by
-- assert_stockout_events_parent_matches_sale_line.sql, and the residual
-- occurrence-identity gap is reported (as a warning, not silently) by
-- assert_stockout_fulfilment_agrees_with_sale_lines.sql.
--
-- The structural checks below are cheap and hold on every populated slot: a row
-- in a LOSS feed never records zero loss, never fulfils more than was requested,
-- and its three quantities are internally consistent. `assert_stockout_events_
-- reconcile.sql` owns the priced side of the same row.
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
        when not has_sale_parent and abs(requested_quantity - lost_quantity) > 0.001
            then 'walk-away did not lose the whole request'
        when lost_quantity <= 0
            then 'a lost-sales row that lost nothing is not a loss'
        when fulfilled_quantity < 0
            then 'negative fulfilled quantity'
        when fulfilled_quantity > requested_quantity + 0.001
            then 'fulfilled more than was requested'
        when abs(requested_quantity - fulfilled_quantity - lost_quantity) > 0.001
            then 'requested <> fulfilled + lost'
    end as violation
from {{ ref('stg_inv_stockout_events') }}
where (not has_sale_parent and fulfilled_quantity <> 0)
   or (not has_sale_parent and abs(requested_quantity - lost_quantity) > 0.001)
   or lost_quantity <= 0
   or fulfilled_quantity < 0
   or fulfilled_quantity > requested_quantity + 0.001
   or abs(requested_quantity - fulfilled_quantity - lost_quantity) > 0.001
