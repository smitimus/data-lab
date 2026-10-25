{{ config(severity='error') }}

-- A parented stockout may never claim more units than the sale rang up.
--
-- (Rewritten 2026-10-25, t_ceea76bc. The previous version asserted an EXACT
-- per-line equality: every POS stockout row's `fulfilled_quantity` had to equal
-- the sum of `stg_pos_transaction_items.quantity` for the same
-- (transaction, product). That encodes LINE grain, and this feed only carries
-- BASKET grain — the parent is the transaction, so one row per capped line is
-- indistinguishable from one row per capped basket once the join is aggregated.
-- It fired on 138,269 rows of a virgin reseed; 138,269 of them were legitimate.)
--
-- WHY THE OLD ASSERTION COULD NOT HOLD (measured CT107 2026-10-25, virgin reseed
-- at Gitea main be75551; the same numbers reproduce on the source database, so
-- these are the generator's semantics, not ingest drift):
--
--     parented POS (transaction, product) pairs                       138,966
--       no rung-up line at all, fulfilled = 0                         137,242
--       exactly one sale line, fulfilled = line quantity                1,667
--       a sale line exists, fulfilled disagrees with it                    49
--       (of which: sale quantity EXCEEDS the request — a second
--        occurrence of the same product the feed did not record)           14
--
-- The 137,242 are the documented shape: a basket that survives on its other
-- lines still parents the stockout row of a product whose line the shelf could
-- not cover at all, and that line is never written to `transaction_items`
-- (`assert_stockout_events_walk_aways_are_unparented.sql` owns the walk-away
-- half of the same story).
--
-- WHAT IS ASSERTED HERE, and why it is still a hard error
-- `fulfilled_quantity` is not an independent number — the generator caps the sale
-- line at what the shelf could cover and writes BOTH rows from the same
-- `capped_lines` (models/inventory.py `flush_sales`). So a basket can never have
-- rung up FEWER units than the stockout feed says it fulfilled: that would mean
-- the till sold stock the shelf had already refused. Measured: zero violations
-- across all 138,966 pairs, which is exactly what makes it the invariant to keep
-- at error severity. It fires on the two ways this joinder can break:
--   * if `pos.transaction_items.quantity` reverted to the REQUESTED quantity the
--     direction is wrong and nothing trips — that is caught by the exact-match
--     half of the warn-tier test below, not by this one;
--   * if the ingest dropped, duplicated or mis-joined item lines, the rung-up
--     sum falls under the fulfilled count and this fires.
--
-- NOT ASSERTED, deliberately: exact equality. It is unassertable at this grain —
-- a product rung more than once in a basket produces one sale line per
-- occurrence but the feed emits one stockout row per capped line with no line
-- key, so a single stockout row can legitimately sit next to a sale line larger
-- than the units it fulfilled. That gap is verisim t_09e8b318 (line-grain
-- parents, `pos_transaction_item_id`), which the pinned source image does not
-- serve yet. Until it does, the 49 pairs above are reported by
-- assert_stockout_fulfilment_agrees_with_sale_lines.sql as a WARNING with the
-- rows attached, so the defect is visible without gating every pipeline run on a
-- defect only the source can close.
--
-- ONLINE ROWS ARE EXCLUDED, and now that both feeds are present on every slot
-- this is about safety rather than availability: the online order-items route is
-- read in the same window as its parent orders, and a partially-landed window
-- would show up here as a false overclaim. The online half is asserted at warn
-- tier by the sibling test, where a window race is a warning instead of a red
-- build.

with stockouts as (

    select
        pos_transaction_id          as transaction_id,
        product_id,
        count(*)                    as stockout_rows,
        sum(fulfilled_quantity)     as stockout_fulfilled,
        sum(requested_quantity)     as stockout_requested,
        sum(lost_quantity)          as stockout_lost

    from {{ ref('stg_inv_stockout_events') }}
    where channel = 'pos'
      and pos_transaction_id is not null
    group by pos_transaction_id, product_id

),

items as (

    select
        transaction_id,
        product_id,
        count(*)               as line_count,
        sum(quantity::numeric) as rung_up_quantity
    from {{ ref('stg_pos_transaction_items') }}
    group by transaction_id, product_id

),

joined as (

    -- LEFT join, so "fulfilled units with no rung-up line at all" is reported
    -- rather than hidden by filtering to matching rows. rung_up is coalesced
    -- only inside the comparison, so a missing line is a 0 and trips the same
    -- branch: 0 rung up < any fulfilled quantity.
    select
        s.transaction_id,
        s.product_id,
        s.stockout_rows,
        s.stockout_fulfilled,
        s.stockout_requested,
        s.stockout_lost,
        i.line_count,
        coalesce(i.rung_up_quantity, 0) as rung_up_quantity
    from stockouts s
    left join items i
        on  i.transaction_id = s.transaction_id
        and i.product_id     = s.product_id

)

select
    transaction_id,
    product_id,
    stockout_rows,
    stockout_fulfilled,
    stockout_requested,
    stockout_lost,
    line_count,
    rung_up_quantity,
    case
        when line_count is null
            then 'fulfilled units for a product with no rung-up line on the parented transaction'
        else 'basket fulfilled more units than the sale rang up'
    end as violation
from joined
where stockout_fulfilled > rung_up_quantity + 0.001
