-- Lost-sales / safety-stock view: what each store-SKU-day was asked for, what the
-- till could ring up, and the priced gap between them.
-- Grain: one row per (location_id, product_id, demand_date).
--
-- This is the payoff of the t_959cd040 work, and the reason the ingest is
-- worth the two routes it adds. Before that card the generator floored stock at
-- zero and wrote the sale at the FULL requested quantity, so the feed booked
-- revenue for items the store did not have and no analyst could tell the
-- difference. The evidence is on the pre-change EDW (measured 2026-10-02, test
-- slot): 151 of 1485 store-SKU rows pinned at zero while 704,124 units were
-- still sold against them — a "revenue" stream with no inventory behind it.
--
-- BOTH INPUTS, AND WHY BOTH ARE NEEDED.
--   * stg_inv_stockout_events is the EVENT feed: one row per sale line that
--     came up short, with the exact quantity and value lost. It is the only
--     source of the walk-away signal — a basket abandoned because the shelf was
--     empty is never written as a sale, so it appears nowhere else in the EDW.
--   * stg_inv_sku_demand_daily is the DEMAND feed: requested/fulfilled/lost per
--     store-SKU-day, including the days nothing was lost. It supplies the
--     denominator — a fill rate is only interpretable against the demand it
--     failed to meet, and a SKU with zero losses on a day it had no demand is
--     not a healthy SKU.
--
-- The mart is built from the DEMAND ledger (one row per store-SKU-day, already
-- aggregated and already reconciled by its own test) and LEFT-JOINED to the
-- event feed for the event-grain detail that the ledger does not carry: how
-- many separate lines were short, how many were walk-aways, and the channel
-- mix. Inverting that — driving from the events — would produce a row per
-- loss event, so two short lines on one day would be two rows and a day with no
-- loss would be missing entirely. A "lost sales by day" report that silently
-- omits the healthy days cannot show a fill-rate trend.
--
-- RE-BASELINE, and the honest reading of the columns:
--   * `fill_rate` / `loss_rate` fall as t_959cd040 lands. That is the card
--     working, not a demand collapse: the same demand is now recorded as lost
--     instead of being rung up. A falling fill rate with flat demand is the
--     signal; a falling fill rate with falling demand is a different story, and
--     `requested_units` is the column that tells them apart.
--   * `units_sold_30d` on mart_inventory_turnover means FULFILLED units, and
--     `days_of_supply` divides on-hand by that. For a SKU that is now short,
--     the denominator is the units it could NOT sell, so cover reads long for
--     exactly the SKUs that are running out. Compare `days_of_supply` against
--     `fill_rate` here before believing a cover figure: a SKU with high cover
--     and low fill rate is not overstocked, it is unfulfillable.
--
-- 261116 — THE LEDGER COLUMNS CAN READ 2-7x HIGH ON A SLOT INGESTED BEFORE THE
-- REPAIR. The generator wrote `inv.sku_demand_daily` with
-- `lost_units = lost_units + EXCLUDED.lost_units`, so a day a forced backfill
-- re-generated KEPT the row it replaced and added the new one on top — and
-- `lost_units` / `lost_value` / `fill_rate` here come from that ledger. Measured
-- on dev/106 before the repair: 309,481.4 lost units against the event feed's
-- 112,640.7, 13,064 store-SKU-days at 1.90x-8.05x per closed day. verisim 160c473
-- (t_7e719944) fixes the write — the forced clear now deletes the ledger over its
-- window — and a slot re-ingested BEFORE it keeps the inflated rows until it is
-- re-generated on an image that carries the fix; there is no in-place SQL repair,
-- because requested/fulfilled are not recoverable from the event feed. dev/106 was
-- repaired on 2026-11-16 exactly that way: every closed day now reads 1.00x and
-- `ledger_vs_event_unit_gap` is exactly 0, asserted in both directions by
-- tests/assert_lost_sales_ledger_matches_event_feed.sql.
--
-- EMPTY ON A SLOT THAT PREDATES t_959cd040, by construction — both inputs
-- degrade to empty sets there (see stg_inv_stockout_events.sql). This is a
-- table for a reseeded slot, not a defect to report against this one.

{{
    config(
        materialized='table'
    )
}}

with demand as (

    select * from {{ ref('stg_inv_sku_demand_daily') }}

),

events as (

    select * from {{ ref('stg_inv_stockout_events') }}

),

locations as (

    select location_id, location_name, location_type, city, state
    from {{ ref('stg_locations') }}

),

products as (

    -- stg_pos_products RENAMES the two columns this model reaches for: the
    -- source's `name` is projected as `product_name`, and `current_price` as
    -- `unit_price` (the raw names survive only inside that view). Selecting the
    -- raw names here does not error at parse time in dbt — it fails at build
    -- with `column "name" does not exist`, which takes this table AND the eight
    -- tests on it down (t_157b7f45). Use the renamed columns.
    select product_id, sku, product_name, category, department_id, unit_cost, unit_price
    from {{ ref('stg_pos_products') }}

),

-- Event-grain detail per store-SKU-day. Walk-aways counted separately because
-- they are the rows with no parent sale: a basket the shelf could not cover at
-- all. They are the strongest single indicator that the reorder point is set
-- too low, because the shopper gave up rather than substituting.
event_rollup as (

    select
        location_id,
        product_id,
        event_dt::date              as demand_date,
        count(*)                    as short_line_count,
        count(*) filter (where not has_sale_parent)  as walk_away_count,
        count(*) filter (where channel = 'pos')     as pos_short_lines,
        count(*) filter (where channel = 'online')  as online_short_lines,
        sum(lost_quantity)          as event_lost_units,
        sum(lost_value)             as event_lost_value,
        max(event_dt)               as last_short_event_dt
    from events
    group by location_id, product_id, event_dt::date

),

-- Stock-cover context: the on-hand that could not cover the day's demand. This
-- is the "why" behind a loss on a given day, and it is a left join because a
-- store-SKU may have a demand day with no row in stock_levels.
stock as (

    select
        product_id,
        location_id,
        quantity_on_hand,
        reorder_point,
        reorder_qty,
        last_updated
    from {{ ref('stg_inv_stock_levels') }}

),

joined as (

    select
        d.location_id,
        d.product_id,
        d.demand_date,
        l.location_name,
        l.location_type,
        l.city,
        l.state,
        p.sku,
        p.product_name,
        p.category,
        p.department_id,
        p.unit_cost,
        p.unit_price       as current_price,
        d.requested_units,
        d.fulfilled_units,
        d.lost_units,
        d.lost_value,
        d.lost_unit_rate,
        d.line_count,
        d.last_updated                        as demand_last_updated,
        coalesce(e.short_line_count, 0)        as short_line_count,
        coalesce(e.walk_away_count, 0)        as walk_away_count,
        coalesce(e.pos_short_lines, 0)        as pos_short_lines,
        coalesce(e.online_short_lines, 0)     as online_short_lines,
        e.last_short_event_dt,
        -- The ledger and the event feed are two views of the same loss. They are
        -- reported side by side rather than reconciled here so a divergence is
        -- VISIBLE on the row instead of being hidden by a join that drops one
        -- side: a non-zero difference on a day with losses means the ledger's
        -- accumulator and the event log disagree, which is a source-side fact
        -- (assert_stockout_events_reconcile.sql and
        -- assert_sku_demand_daily_reconcile.sql each own their own split).
        coalesce(e.event_lost_units, 0)        as event_lost_units,
        coalesce(e.event_lost_value, 0)       as event_lost_value,
        round(coalesce(e.event_lost_units, 0) - d.lost_units, 3)
                                            as ledger_vs_event_unit_gap,
        s.quantity_on_hand,
        s.reorder_point,
        s.reorder_qty,
        s.last_updated                        as stock_last_updated
    from demand d
    join locations l on l.location_id = d.location_id
    left join products p on p.product_id = d.product_id
    left join event_rollup e
        on  e.location_id  = d.location_id
        and e.product_id   = d.product_id
        and e.demand_date  = d.demand_date
    left join stock s
        on  s.location_id  = d.location_id
        and s.product_id   = d.product_id

)

select
    j.*,

    -- Fill rate: the share of demand the shelf met. Null (not 0) when there was
    -- no demand to fill, because "100% of nothing" is not a fill rate and
    -- averaging a 0 into a store's trend would understate it.
    case
        when j.requested_units > 0
            then round((j.fulfilled_units / j.requested_units)::numeric, 4)
    end                                             as fill_rate,

    -- Reorder signal. `BELOW_REORDER_AT_DEMAND` is the actionable one: the shelf
    -- was under its reorder point while demand was unmet. `NO_STOCK_ROW` is kept
    -- separate from `BELOW_REORDER_POINT` because a missing stock_levels row is
    -- a data gap, and folding it into "we are fine" would hide it.
    case
        when j.quantity_on_hand is null                then 'NO_STOCK_ROW'
        when j.lost_units <= 0                          then 'OK'
        when j.quantity_on_hand = 0                     then 'SOLD_OUT'
        when j.reorder_point is not null
             and j.quantity_on_hand < j.reorder_point   then 'BELOW_REORDER_AT_DEMAND'
        else 'COVERED_BUT_SHORT'
    end                                             as stockout_status,

    -- True cover: on-hand against the demand rate, NOT the fulfilled rate. This
    -- is the number mart_inventory_turnover cannot currently compute: it divides
    -- on-hand by units actually rung up, so a SKU failing to sell shows long
    -- cover. Here the denominator is requested units, which is what the shelf
    -- was asked for.
    case
        when j.requested_units > 0 and j.quantity_on_hand is not null
            then round((j.quantity_on_hand / j.requested_units)::numeric, 2)
    end                                             as days_of_demand_cover,

    -- Whether the reorder point is doing its job. A SKU short on days it still
    -- held above its reorder point is one whose reorder_point is set too low for
    -- its demand — the arithmetic that used to be inert now has a measurement.
    case
        when j.lost_units > 0
             and j.reorder_point is not null
             and j.quantity_on_hand >= j.reorder_point
            then true
        else false
    end                                             as short_above_reorder_point,

    -- Lost margin, not lost revenue: the revenue was never booked, so the
    -- cost of the units that walked is what the store actually bore. unit_cost
    -- is nullable in stg_pos_products, so this falls back to 0 rather than
    -- nulling the column for a whole store's margin total.
    round((coalesce(j.unit_cost, 0) * j.lost_units)::numeric, 2)
                                                as lost_margin_estimate

from joined j