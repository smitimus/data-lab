-- Inventory turnover & stock aging by product/location, with margin context.
-- Grain: one row per (product_id, location_id)
--
-- Extends the original mart_inventory_turnover with cost/margin context:
--   unit_cost, unit_price, margin_pct   (from stg_pos_products)
--   gross_margin_proxy = units_sold_30d * (unit_price - unit_cost)
-- (Source: data-lab#27)

with stock as (
    select
        product_id,
        location_id,
        quantity_on_hand,
        quantity_available,
        reorder_point,
        is_below_reorder,
        last_updated
    from {{ ref('stg_inv_stock_levels') }}
),

locations as (
    select location_id, location_name, city, state
    from {{ ref('stg_locations') }}
    where location_type = 'store'
),

last_receipt as (
    select
        ri.product_id,
        r.location_id,
        max(r.received_dt) as last_receipt_dt
    from {{ ref('stg_inv_receipt_items') }} ri
    join {{ ref('stg_inv_receipts') }} r on r.receipt_id = ri.receipt_id
    group by ri.product_id, r.location_id
),

recent_sales as (
    select
        ti.product_id,
        ti.location_id,
        sum(ti.quantity) as units_sold_30d,
        count(distinct date_trunc('day', ti.transaction_dt)) as days_with_sales_30d
    from {{ ref('stg_pos_transaction_items') }} ti
    where ti.transaction_dt >= current_date - interval '30 days'
    group by ti.product_id, ti.location_id
),

receipt_volume as (
    select
        ri.product_id,
        r.location_id,
        sum(ri.quantity)             as total_units_received,
        count(distinct r.receipt_id) as receipt_count
    from {{ ref('stg_inv_receipt_items') }} ri
    join {{ ref('stg_inv_receipts') }} r on r.receipt_id = ri.receipt_id
    where r.received_dt >= current_date - interval '60 days'
    group by ri.product_id, r.location_id
),

products as (
    select
        product_id,
        -- `stg_pos_products` already renamed raw `products.name` to
        -- `product_name` and carried `category` through, so the mart reads them
        -- under those names. Selecting raw `name` here fails with
        -- `column "name" does not exist` -- measured, not assumed.
        product_name,
        category,
        unit_cost,
        unit_price,
        margin_pct
    from {{ ref('stg_pos_products') }}
)

select
    s.product_id,
    s.location_id,
    l.location_name,
    l.city,
    l.state,
    -- Product label and category, carried from the catalogue join below.
    --
    -- `sm_inventory_turnover.yml` declared `product_name` and `category` as
    -- categorical dimensions while this mart projected neither, so both
    -- resolved to a missing column at QUERY time: `dbt parse` and `dbt build`
    -- were both green and only
    --   mf query --metrics units_sold_30d --group-by inventory_turnover__product_name
    -- failed, with `column "product_name" does not exist` (t_d6812b2a).
    --
    -- Grain is unchanged and provably so: (product_id, location_id), and both
    -- columns are drawn from the ONE product row the join already resolved,
    -- which is the join key. Measured on CT107: 1485 rows = 495 products x 3
    -- locations, 495/495 mart product_ids resolve to raw_pos.products, and
    -- `name` is single-valued per product_id (495 ids / 494 names -- two
    -- products share the name 'Fisher, Ham'). So these are functionally
    -- dependent on product_id and cannot change a row count, a grain or a
    -- fan-out.
    --
    -- `product_name` is a LABEL, never a key (docs/product-name-is-not-a-key.md,
    -- t_0671339e): it is built as brand || ' ' || subcategory and is not
    -- unique. Grouping by it merges those two real products. Join, group,
    -- dedupe and filter on product_id; read this column for display.
    p.product_name,
    p.category,
    s.quantity_on_hand,
    s.quantity_available,
    s.reorder_point,
    s.is_below_reorder,
    lr.last_receipt_dt,
    extract(day from (current_timestamp - lr.last_receipt_dt))::int
        as days_since_last_receipt,
    coalesce(rs.units_sold_30d, 0)                              as units_sold_30d,
    coalesce(rs.days_with_sales_30d, 0)                         as days_with_sales_30d,
    coalesce(rv.total_units_received, 0)                        as total_units_received_60d,
    coalesce(rv.receipt_count, 0)                               as receipt_count_60d,
    p.unit_cost,
    p.unit_price,
    p.margin_pct,
    coalesce(rs.units_sold_30d, 0) * (coalesce(p.unit_price, 0) - coalesce(p.unit_cost, 0))
        as gross_margin_proxy,
    greatest(coalesce(rs.units_sold_30d, 0) / 30.0, 0.01)
        as daily_sell_rate,
    case
        when s.quantity_on_hand > 0
            then round(s.quantity_on_hand / greatest(coalesce(rs.units_sold_30d, 0) / 30.0, 0.01), 1)
        else null
    end                                                         as days_of_supply,
    case
        when s.quantity_on_hand > 0 and coalesce(rs.units_sold_30d, 0) > 0
            then round((coalesce(rs.units_sold_30d, 0) * 12.0) / nullif(s.quantity_on_hand, 0), 1)
        else 0
    end                                                         as estimated_annual_turnover,
    case
        when s.quantity_on_hand = 0                             then 'OUT_OF_STOCK'
        when coalesce(rs.units_sold_30d, 0) = 0
            and s.quantity_on_hand > 0                          then 'DEAD_STOCK'
        when s.quantity_on_hand > coalesce(rs.units_sold_30d, 0) * 2
            and coalesce(rs.units_sold_30d, 0) > 0              then 'OVERSTOCKED'
        when s.is_below_reorder                                 then 'REORDER_NEEDED'
        when lr.last_receipt_dt is null
            and s.quantity_on_hand > 0                          then 'NO_RECEIPT_HISTORY'
        else 'HEALTHY'
    end                                                         as stock_aging_category,
    s.last_updated
from stock s
join locations l on l.location_id = s.location_id
left join last_receipt lr on lr.product_id = s.product_id and lr.location_id = s.location_id
left join recent_sales rs on rs.product_id = s.product_id and rs.location_id = s.location_id
left join receipt_volume rv on rv.product_id = s.product_id and rv.location_id = s.location_id
left join products p on p.product_id = s.product_id
