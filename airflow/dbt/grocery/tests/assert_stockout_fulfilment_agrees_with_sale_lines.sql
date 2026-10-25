{{ config(severity='warn') }}

-- The stockout feed's fulfil count vs the sale line that should explain it.
--
-- WHY THIS IS A WARNING AND NOT AN ERROR (t_ceea76bc, 2026-10-25)
-- At BASKET grain the two feeds cannot be reconciled exactly, and the rows that
-- disagree are a source defect rather than a transform defect — so this reports
-- them with their keys attached instead of gating the pipeline on a fix only the
-- generator can make.
--
-- MEASURED on CT107 after a virgin reseed (Gitea main be75551), and reproduced
-- byte-for-byte against `inv.stockout_events` / `pos.transaction_items` on the
-- source database, i.e. the source writes these pairs, the ingest does not
-- create them:
--
--     channel   (parent, product) pairs   sale line exists, fulfil disagrees
--     pos                           138,966                                49
--     online                         37,265                                27
--
-- The 76 pairs split into two shapes, and they need DIFFERENT owners:
--
--   1. the sale quantity EXCEEDS the request on the stockout row
--      (e.g. requested 1, fulfilled 0, one sale line of 3 units). The same
--      product appears more than once in the basket, the feed wrote a stockout
--      row for one occurrence and the till wrote a line for the other. NOT a
--      contradiction — an OCCURRENCE-IDENTITY gap. Fixed by verisim t_09e8b318
--      (`pos_transaction_item_id` / `online_order_item_id`, which the pinned
--      source image does not serve yet); until then no join in this project can
--      attribute a stockout row to its line.
--
--   2. the sale quantity is fully explained by the request and the fulfil count
--      still disagrees (e.g. requested 2, fulfilled 0, lost 2 — and the till
--      rang up 2 units of that product). That is a genuine contradiction in the
--      source: a lost unit that was, in fact, sold. Filed to verisim as its own
--      defect with these keys (see t_ceea76bc's handoff).
--
-- Severity warn is the deliberate landing place: an error-severity version of
-- this test is red on every slot built from zero and would hide a NEW break
-- (the failure mode t_e8dd729a was carded for). It goes back to error when the
-- source serves line-grain parents and the 76 pairs are zero.
--
-- Both channels are covered here — a partially-landed online window can only
-- produce a warning, never a red build (see the error-tier sibling's header).

with pos as (

    select
        'pos' as channel,
        s.pos_transaction_id as parent_id,
        s.product_id,
        count(*)                                  as stockout_rows,
        sum(s.fulfilled_quantity)                 as stockout_fulfilled,
        sum(s.requested_quantity)                 as stockout_requested,
        sum(s.lost_quantity)                      as stockout_lost,
        i.line_count,
        coalesce(i.rung_up_quantity, 0)           as rung_up_quantity
    from {{ ref('stg_inv_stockout_events') }} s
    left join (
        select transaction_id, product_id,
               count(*) as line_count, sum(quantity::numeric) as rung_up_quantity
        from {{ ref('stg_pos_transaction_items') }}
        group by transaction_id, product_id
    ) i
      on i.transaction_id = s.pos_transaction_id
     and i.product_id     = s.product_id
    where s.channel = 'pos'
      and s.pos_transaction_id is not null
    group by 1, 2, 3, i.line_count, i.rung_up_quantity

),

onl as (

    select
        'online' as channel,
        s.online_order_id as parent_id,
        s.product_id,
        count(*)                                  as stockout_rows,
        sum(s.fulfilled_quantity)                 as stockout_fulfilled,
        sum(s.requested_quantity)                 as stockout_requested,
        sum(s.lost_quantity)                      as stockout_lost,
        i.line_count,
        coalesce(i.rung_up_quantity, 0)           as rung_up_quantity
    from {{ ref('stg_inv_stockout_events') }} s
    left join (
        select order_id as transaction_id, product_id,
               count(*) as line_count, sum(quantity::numeric) as rung_up_quantity
        from {{ ref('stg_online_order_items') }}
        group by order_id, product_id
    ) i
      on i.transaction_id = s.online_order_id
     and i.product_id     = s.product_id
    where s.channel = 'online'
      and s.online_order_id is not null
    group by 1, 2, 3, i.line_count, i.rung_up_quantity

),

joined as (
    select * from pos
    union all
    select * from onl
)

select
    channel,
    parent_id,
    product_id,
    stockout_rows,
    stockout_fulfilled,
    stockout_requested,
    stockout_lost,
    line_count,
    rung_up_quantity,
    case
        when line_count is null
            then 'fulfilled units but the parent has no rung-up line for this product'
        when rung_up_quantity > stockout_requested + 0.001
            then 'sale line exceeds the request - occurrence identity (verisim t_09e8b318)'
        else 'sale line matches the request but the fulfil count disagrees - source contradiction'
    end as shape
from joined
where rung_up_quantity > 0
  and abs(stockout_fulfilled - rung_up_quantity) > 0.001
order by channel, parent_id, product_id
