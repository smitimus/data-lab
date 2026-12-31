-- Category-level shelf-price change activity (t_94abe5ec).
-- Grain: ONE ROW PER `category` (the product master's own category bucket).
--
-- WHY THIS MART EXISTS. raw_pos.price_history is ingested and staged
-- (stg_pos_price_history) but no model consumed it, so the source reached no
-- visual (reach map gap t_94abe5ec, decision desk option 1: build the
-- price-change mart + one tile). mart_product_price_elasticity USED to read its
-- x-axis from this table, but since t_75b61c1a it regresses on the REALISED
-- units-weighted price from int_pos_sales_enriched instead (the shelf price
-- disagreed with the till on 0.52% of product-days). That left the whole
-- feed with no consumer; this mart is the consumer, and it answers the
-- question the price history actually IS an audit trail for: how often is the
-- shelf price being re-priced, in which direction, and by how much — by category.
--
-- THE PRICE SERIES IS `new_price` ORDERED BY (changed_at, price_history_id),
-- NEVER `old_price`. Measured at the source (verisim pos.price_history,
-- 2026-12-30) and in staging on the generator's seeded backfill rows (the
-- midnight-stamped points seed_price_history writes over its historical
-- window): the two historical seed batches (2026-11-30 and 2026-12-07, 495
-- rows each) carry `old_price` = the FOLLOWING, NEWER point's price
-- (old_price = lead(new_price) on all 495 rows of each batch), so
-- (new_price - old_price) is sign-INVERTED there. The seed walk's NEWEST
-- point (2026-12-13, the seed day, days_ago = 0) instead carries its OWN
-- new_price (old_price = new_price on all 495 rows — elasticity.py's
-- sample_price_paths sets the last point's old_price to its own price), so
-- (new_price - old_price) is 0 there, not inverted. Realtime rows carry the
-- true PREVIOUS level (old_price = lag(new_price), 1,623/1,623). No single
-- `old_price` convention holds across the three regimes, so never read it.
-- Ordered by changed_at, the recorded level `new_price` chains correctly in
-- every regime — measured on test/107 2026-12-30: 2515 real change events
-- across 495 SKUs in 26 categories over 2026-11-30..2026-12-30. Filed for
-- Verisim Dev; this mart does not depend on the columns being fixed.
--
-- WHAT A "CHANGE" IS HERE. One event per recorded row whose `new_price` differs
-- from the SKU's PREVIOUS recorded level (lag over changed_at). Rows that
-- repeat the previous level are counted separately (unchanged_record_count),
-- and each SKU's first recorded row is its opening level, not a change — so
-- recorded_row_count = sku_count + change_count + unchanged_record_count.
--
-- THE NET MOVE IS A MEAN OF PER-SKU MOVES, NOT A CATEGORY TOTAL. avg_net_change_pct
-- is the mean over the category's SKUs of (last_level - first_level) / first_level
-- * 100 — equal weight per SKU on purpose, so one heavily re-priced SKU cannot
-- dominate the category's drift. Step measures (avg_abs_change_pct,
-- max_increase_pct, max_decrease_pct) are over change EVENTS, each percentage
-- rounded to 2 dp; they are not additive across rows.
--
-- DEGRADES TO AN EMPTY SET on a slot whose price_history holds no rows (a fresh
-- slot before the generator's backfill): a group by over zero rows gives zero
-- rows, never fabricated categories of zeroes. No wall clock is read, so a
-- fixed data dir re-derives identically.
--
-- Charted on Store — Sales, Promotions & Pricing ("Price Change Activity by
-- Category", a `table` tile: the dataset is a dateless per-category snapshot).

{{ config(materialized='table') }}

with history as (
    select
        ph.product_id,
        ph.price_history_id,
        ph.changed_at,
        ph.changed_date,
        ph.new_price,
        lag(ph.new_price) over w                      as prev_price,
        row_number() over w                           as record_seq,
        count(*) over (partition by ph.product_id)    as records_per_product
    from {{ ref('stg_pos_price_history') }} ph
    window w as (partition by ph.product_id order by ph.changed_at, ph.price_history_id)
),

classified as (
    select
        h.product_id,
        h.changed_date,
        h.new_price,
        h.prev_price,
        h.record_seq,
        h.records_per_product,
        case
            when h.prev_price is not null and h.new_price <> h.prev_price and h.prev_price > 0
            then (h.new_price - h.prev_price) / h.prev_price * 100.0
        end                                           as change_pct
    from history h
),

product_roll as (
    select
        product_id,
        max(case when record_seq = 1 then new_price end)                    as first_price,
        max(case when record_seq = records_per_product then new_price end)  as last_price,
        count(*) filter (where prev_price is not null and new_price <> prev_price) as change_count
    from classified
    group by product_id
),

category_base as (
    select
        prod.category,
        count(distinct c.product_id)                      as sku_count,
        count(*)                                          as recorded_row_count,
        count(*) filter (
            where c.prev_price is not null and c.new_price = c.prev_price
        )                                                 as unchanged_record_count,
        min(c.changed_date)                               as first_change_date,
        max(c.changed_date)                               as last_change_date
    from classified c
    join {{ ref('stg_pos_products') }} prod on prod.product_id = c.product_id
    group by prod.category
),

category_sku as (
    select
        prod.category,
        count(*) filter (where r.change_count > 0)        as sku_changed_count,
        round(
            avg(
                case
                    when r.first_price is not null and r.first_price > 0
                    then (r.last_price - r.first_price) / r.first_price * 100.0
                end
            ),
            2
        )                                                 as avg_net_change_pct
    from product_roll r
    join {{ ref('stg_pos_products') }} prod on prod.product_id = r.product_id
    group by prod.category
),

category_events as (
    select
        prod.category,
        count(*)                                          as change_count,
        count(*) filter (where c.change_pct > 0)          as price_increase_count,
        count(*) filter (where c.change_pct < 0)          as price_decrease_count,
        round(avg(abs(c.change_pct)), 2)                  as avg_abs_change_pct,
        round(max(c.change_pct), 2)                       as max_increase_pct,
        round(min(c.change_pct), 2)                       as max_decrease_pct
    from classified c
    join {{ ref('stg_pos_products') }} prod on prod.product_id = c.product_id
    where c.prev_price is not null and c.new_price <> c.prev_price
    group by prod.category
)

select
    b.category,
    b.sku_count,
    coalesce(s.sku_changed_count, 0)    as sku_changed_count,
    coalesce(e.change_count, 0)         as change_count,
    coalesce(e.price_increase_count, 0) as price_increase_count,
    coalesce(e.price_decrease_count, 0) as price_decrease_count,
    e.avg_abs_change_pct,
    e.max_increase_pct,
    e.max_decrease_pct,
    s.avg_net_change_pct,
    b.unchanged_record_count,
    b.recorded_row_count,
    b.first_change_date,
    b.last_change_date
from category_base b
left join category_sku s on s.category = b.category
left join category_events e on e.category = b.category
order by b.category
