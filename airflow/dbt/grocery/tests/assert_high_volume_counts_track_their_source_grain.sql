{{ config(severity='error', tags=['post_marts']) }}

-- assert_high_volume_counts_track_their_source_grain
--
-- WHY THIS EXISTS (t_6a1efd3c)
-- ---------------------------
-- marts.yml used to carry an absolute `max_value` on 46 row-count tests. On the
-- fulfillment/supply-chain models that number was 10,000 and on
-- int_pos_sales_enriched it was 5,000,000 — constants sized for a seeded test
-- slot. Measured on dev 106, 2026-11-15: int_pos_sales_enriched held 7,675,372
-- rows and the fulfillment marts held one row per store order, so the ceilings
-- fired on a slot that was simply bigger. They were also duplicated effort: the
-- count they bound is a function of the source's volume, so the only way to keep
-- them green is to raise them, which turns a guard into a calendar entry.
--
-- This test does the ceiling's actual job WITHOUT a constant. Each model below
-- can produce at most one row per grain key of the relation it is built from, so
-- its row count is bounded by a LIVE count of those keys. The bound scales with
-- the slot by construction: more orders on a bigger slot raise both sides.
--
-- WHAT IT CATCHES THAT THE OLD CEILING COULD NOT
-- ---------------------------------------------
-- A fan-out. `mart_order_cycle_time` reads `int_fulfillment_enriched`, which is
-- `select distinct on (o.order_id)` over stg_ordering_store_orders: one row per
-- store order. A join added upstream that multiplied rows would break the order
-- grain and be caught here at ANY data volume, whereas a 10,000-row ceiling
-- stays silent on a small slot until the day it does not.
--
-- WHAT IT DOES NOT CLAIM
-- ----------------------
-- A model may legitimately hold FEWER rows than its upstream (an inner join
-- drops rows, and `mart_fulfillment_pick_accuracy` only sees orders that
-- reached fulfillment), so the comparison is `<=`, not equality. Equality where
-- it is genuinely guaranteed is asserted where the join semantics live:
-- assert_intermediate_layer_is_not_stale.sql (int_pos_sales_enriched) and
-- assert_loyalty_marts_reconcile.sql (the two loyalty marts).
--
-- A passing test returns 0 rows.

with bounds as (

    -- [model count, the live count of the grain keys it is built from]
    select 'int_fulfillment_enriched'          as model_name,
           (select count(*) from {{ ref('int_fulfillment_enriched') }})        as actual,
           -- one row per store order: int_fulfillment_enriched.sql selects
            -- `distinct on (o.order_id)` from this relation
           (select count(*) from {{ ref('stg_ordering_store_orders') }})       as max_rows
    union all
    select 'mart_order_cycle_time',
           (select count(*) from {{ ref('mart_order_cycle_time') }}),
           (select count(*) from {{ ref('stg_ordering_store_orders') }})
    union all
    select 'mart_supply_chain_summary',
           (select count(*) from {{ ref('mart_supply_chain_summary') }}),
           (select count(*) from {{ ref('stg_ordering_store_orders') }})
    union all
    select 'mart_fulfillment_pick_accuracy',
           (select count(*) from {{ ref('mart_fulfillment_pick_accuracy') }}),
           -- one row per fulfillment order (mart joins stg_fulfillment_items
           -- to stg_fulfillment_orders)
           (select count(*) from {{ ref('stg_fulfillment_orders') }})
    union all
    -- The panel is one row per (product, day) that sold, so it cannot exceed
    -- the number of distinct product-days in the enriched sales table.
    select 'int_price_elasticity_panel',
           (select count(*) from {{ ref('int_price_elasticity_panel') }}),
           (select count(*) from (
                select distinct product_id, transaction_date
                from {{ ref('int_pos_sales_enriched') }}
                where product_id is not null
                  and quantity > 0
                  and unit_price > 0) pd)
    union all
    -- ... and the mart is one row per (product, month) in that panel.
    select 'mart_product_price_elasticity',
           (select count(*) from {{ ref('mart_product_price_elasticity') }}),
           (select count(*) from (
                select distinct product_id, sale_month
                from {{ ref('int_price_elasticity_panel') }}) pm)

)

select model_name,
       actual,
       max_rows,
       actual - max_rows as over_by
from bounds
where actual > max_rows
order by model_name
