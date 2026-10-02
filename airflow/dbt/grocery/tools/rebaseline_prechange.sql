\set ON_ERROR_STOP on
-- Re-baseline evidence for t_959cd040: every consumer of line-item quantity and
-- of quantity_on_hand, measured on the dev EDW (which still holds PRE-change data).
-- Run inside the postgres container.

\echo '=== 1. how many models read line-item quantity, and how ==='
select
    'stg_pos_transaction_items.quantity' as src,
    count(*)                             as rows,
    min(quantity::numeric)               as min_q,
    max(quantity::numeric)               as max_q,
    sum(quantity::numeric)               as units
from staging.stg_pos_transaction_items;

\echo '=== 2. THE TRAP: store-SKU rows pinned at zero while sales still flow ==='
-- A quantity_on_hand of 0 with units sold against it is the pre-t_959cd040
-- signature: the shelf was empty and the till sold from it anyway.
with sold as (
    select product_id, location_id, sum(quantity::numeric) as units_sold_30d
    from staging.stg_pos_transaction_items
    where transaction_dt >= current_date - interval '30 days'
    group by product_id, location_id
)
select
    count(*)                                          as store_skus_at_zero,
    count(*) filter (where s.units_sold_30d > 0)      as still_selling,
    round(100.0 * count(*) filter (where s.units_sold_30d > 0)
          / nullif(count(*), 0), 1)                   as pct_selling_at_zero,
    sum(s.units_sold_30d) filter (where s.units_sold_30d > 0) as units_sold_at_zero
from staging.stg_inv_stock_levels sl
join sold s on s.product_id = sl.product_id and s.location_id = sl.location_id
where sl.quantity_on_hand = 0;

\echo '=== 3. distinct store-SKU rows total (the denominator the card quotes) ==='
select count(*) as store_skus, count(*) filter (where quantity_on_hand = 0) as at_zero
from staging.stg_inv_stock_levels;

\echo '=== 4. mart_inventory_turnover: which consumers sit on the ambiguous signal ==='
-- days_of_supply uses FULFILLED units as the sell rate. Under the new generator
-- semantics that is no longer demand, so cover reads long for exactly the SKUs
-- that are short. This is the mart that needs the join to sku_demand_daily.
select
    stock_aging_category,
    count(*)                                                as rows,
    round(avg(units_sold_30d)::numeric, 2)                  as avg_units_sold_30d,
    round(avg(daily_sell_rate)::numeric, 3)                 as avg_daily_rate,
    round(avg(days_of_supply)::numeric, 2)                  as avg_days_of_supply,
    count(*) filter (where days_of_supply is null)          as null_days_of_supply
from mart.mart_inventory_turnover
group by stock_aging_category
order by rows desc;