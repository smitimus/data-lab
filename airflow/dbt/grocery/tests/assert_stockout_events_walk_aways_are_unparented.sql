{{ config(severity='error') }}

-- THREE SHAPES, NOT TWO. A stockout row answers one of three questions, and this
-- test names all three instead of collapsing two of them into one.
--
-- THIS TEST EXISTS TO STOP THE MOST LIKELY WRONG REPAIRS OF THIS FEED. When
-- `stg_inv_stockout_events` lands with a `relationships` test on
-- pos_transaction_id / online_order_id, the reflex reading of the nullable parent
-- is "these are orphans, add a not_null, or left-join them away". Both would
-- destroy the signal this table was built to carry: a line the shelf could not
-- cover AT ALL is granted 0, the channel drops it from the basket because
-- `pos.transaction_items` carries CHECK (quantity > 0) — an empty basket is
-- unwritable — so no sale row exists to point at. The generator therefore records
-- the loss with a NULL parent, and its own schema comment says the walk-away is
-- exactly the signal a safety-stock analyst wants. These rows are legitimate, not
-- orphans, and this test is the artifact that keeps the next reader from
-- "fixing" them.
--
-- TWO GRAINS. `pos_transaction_id` / `online_order_id` name the BASKET and are set
-- whenever a sale row was written for it, which INCLUDES the shopper who bought
-- everything except the one product that was out of stock. `pos_transaction_item_id`
-- / `online_order_item_id` (verisim t_09e8b318) name the exact LINE and are set
-- iff a line row exists to name, i.e. iff fulfilled_quantity > 0. So:
--
--     not has_sale_parent                    -> fulfilled_quantity = 0   WALK-AWAY
--     has_line_parent                        -> fulfilled_quantity > 0   PARTIAL LINE
--     has_sale_parent and not has_line_parent-> fulfilled_quantity = 0   PARTIAL BASKET
--
-- The second arm used to be asserted on the BASKET parent and that was the
-- misreading, not an invariant: it fired on 175,536 legitimate rows of a virgin
-- reseed (CT107 2026-10-25, t_ceea76bc) — 83,312 of 84,665 parented POS rows sat
-- at fulfilled = 0 with 1-14 other lines in the basket. Moving it to the LINE
-- parent makes it exact. The third arm is the interesting one: "a sale was written
-- but this line names no row" is true only for a partial basket, and only because
-- of the CHECK — so if a future generator change let a zero-quantity line through,
-- this arm goes red on rows that should be walk-aways.
--
-- BOTH GATES ARE NEEDED. Arm 3's implication depends on the line parent being
-- AVAILABLE to be absent. On an unreconciled slot it is absent because the column
-- does not exist, which says nothing about the row — and CT107 held 1,941 parented
-- rows with fulfilled > 0 whose line parent was simply unreadable. So:
--   * `line_parent_readable` is computed as DATA, not inferred: any row with a
--     non-null line_parent_id means this slot can see the column;
--   * the line arms are compiled only when the staging RELATION carries the
--     column, so a slot whose view was never rebuilt passes on the structural
--     arms instead of dying with `column does not exist` — a test that cannot run
--     must not report a failure.
--
-- NOT BACKFILLED, AND THAT IS CORRECT. Rows written before t_09e8b318 have a NULL
-- line parent by construction; a NULL there is the truth about those rows, not a
-- gap to be filled.
--
-- Empty model -> zero rows -> pass (see stg_inv_stockout_events.sql).

{% set line_cols = relation_exists('staging', 'stg_inv_stockout_events',
                                   'has_line_parent') %}

with stockouts as (

    select
        stockout_id,
        channel,
        product_id,
        location_id,
        parent_id,
        has_sale_parent,
{% if line_cols %}
        has_line_parent,
        line_parent_id,
        (select count(*) from {{ ref('stg_inv_stockout_events') }}
          where line_parent_id is not null) > 0   as line_parent_readable,
{% else %}
        null::boolean                             as has_line_parent,
        null::text                                as line_parent_id,
        false                                     as line_parent_readable,
{% endif %}
        requested_quantity,
        fulfilled_quantity,
        lost_quantity,
        -- Reported so a reader can tell the three shapes apart at a glance on a
        -- failing row, rather than re-deriving them from the flags.
        case
            when not has_sale_parent            then 'walk_away'
{% if line_cols %}
            when has_line_parent                then 'partial_line'
            else 'partial_basket'
{% else %}
            else 'basket_parented'
{% endif %}
        end                                       as grain
    from {{ ref('stg_inv_stockout_events') }}

)

select
    stockout_id,
    channel,
    grain,
    line_parent_readable,
    product_id,
    location_id,
    parent_id,
    line_parent_id,
    has_sale_parent,
    has_line_parent,
    requested_quantity,
    fulfilled_quantity,
    lost_quantity,
    case
        when not has_sale_parent and fulfilled_quantity <> 0
            then 'walk-away claims a fulfilled quantity but no sale was written'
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
{% if line_cols %}
        when has_line_parent and fulfilled_quantity <= 0
            then 'names a rung-up line but fulfilled nothing (quantity > 0 is CHECKed upstream)'
        when line_parent_readable
         and has_sale_parent and not has_line_parent and fulfilled_quantity <> 0
            then 'partial basket claims a fulfilled quantity but names no line; a line covered 0 units is dropped from the basket (quantity > 0 is CHECKed upstream), so this shape can only be fulfilled = 0'
{% endif %}
    end as violation
from stockouts
where (not has_sale_parent and fulfilled_quantity <> 0)
   or (not has_sale_parent and abs(requested_quantity - lost_quantity) > 0.001)
   or lost_quantity <= 0
   or fulfilled_quantity < 0
   or fulfilled_quantity > requested_quantity + 0.001
   or abs(requested_quantity - fulfilled_quantity - lost_quantity) > 0.001
{% if line_cols %}
   or (has_line_parent and fulfilled_quantity <= 0)
   or (line_parent_readable
       and has_sale_parent and not has_line_parent and fulfilled_quantity <> 0)
{% endif %}
