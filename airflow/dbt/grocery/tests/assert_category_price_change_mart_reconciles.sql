{{ config(severity='error', tags=['post_marts']) }}
-- post_marts: refs a mart, so it must run AFTER run_marts. Untagged, eager
-- indirect selection pulls it into the staging test task and compares fresh
-- staging against the previous mart build (same note as
-- assert_customer_household_marts_reconcile.sql).

-- assert_category_price_change_mart_reconciles (t_94abe5ec)
--
-- Binds mart_category_price_changes back to the staging rows it aggregates
-- (stg_pos_price_history ordered per SKU, joined to stg_pos_products.category):
--
--   1. KEY SETS both ways — the categories in the mart are exactly the
--      categories with priced SKUs in staging. A dropped category or a
--      fabricated one is reported per key.
--   2. MEASURES — per category, every published measure equals an independent
--      recomputation from staging: sku_count, sku_changed_count, change_count,
--      price_increase_count, price_decrease_count, avg_abs_change_pct,
--      max_increase_pct, max_decrease_pct, avg_net_change_pct,
--      unchanged_record_count, recorded_row_count, first_change_date,
--      last_change_date. Catches a fan-out join, a dropped row, or a formula
--      that drifted from the documented one.
--   3. IDENTITIES — price_increase_count + price_decrease_count = change_count;
--      recorded_row_count = sku_count + change_count + unchanged_record_count;
--      sku_changed_count <= sku_count; recorded_row_count > 0.
--   4. NULL CONTRACT — avg_abs_change_pct, max_increase_pct and
--      max_decrease_pct are NULL exactly where change_count = 0 (no events to
--      average, never a 0% fabrication); avg_net_change_pct is present on every
--      category that has SKUs.
--   5. DEGRADED SLOT — an EMPTY stg_pos_price_history (a fresh slot before the
--      generator's backfill) means the mart holds ZERO rows, never a row of
--      zeroes per category.
--
-- The price series used here is `new_price` ordered by (changed_at,
-- price_history_id) — NEVER `old_price`. Up to verisim 1.3.23 the seeded
-- backfill wrote old_price = lead(new_price) (sign-inverted; the seed day's
-- newest point self-referenced); verisim 1.3.24 (t_111f0462, 2026-12-31) fixed
-- the seed walk to the PREVIOUS (older) point, oldest self-referencing, so
-- seeded rows chain old_price = lag(new_price) like realtime rows. Rows seeded
-- by an older build are not rewritten until a fresh bootstrap/reseed. See the
-- mart header.
--
-- Returns offending rows; a passing test returns 0 rows.

with history as (

    select
        ph.product_id,
        ph.price_history_id,
        ph.changed_at,
        ph.changed_date,
        ph.new_price,
        lag(ph.new_price) over w                       as prev_price,
        row_number() over w                            as rn,
        count(*) over (partition by ph.product_id)     as n
    from {{ ref('stg_pos_price_history') }} ph
    window w as (partition by ph.product_id order by ph.changed_at, ph.price_history_id)

),

src as (

    select
        h.product_id,
        h.changed_at,
        h.changed_date,
        h.new_price,
        h.prev_price,
        h.rn,
        h.n,
        prod.category
    from history h
    join {{ ref('stg_pos_products') }} prod on prod.product_id = h.product_id

),

mart as (

    select * from {{ ref('mart_category_price_changes') }}

),

expected as (

    select
        category,
        count(distinct product_id)                              as sku_count,
        count(*)                                                as recorded_row_count,
        count(*) filter (
            where prev_price is not null and new_price = prev_price
        )                                                       as unchanged_record_count,
        min(changed_date)                                       as first_change_date,
        max(changed_date)                                       as last_change_date,
        count(*) filter (
            where prev_price is not null and new_price <> prev_price
        )                                                       as change_count,
        count(*) filter (
            where prev_price is not null and new_price > prev_price
        )                                                       as price_increase_count,
        count(*) filter (
            where prev_price is not null and new_price < prev_price
        )                                                       as price_decrease_count,
        round(avg(
            abs(
                case
                    when prev_price is not null and new_price <> prev_price and prev_price > 0
                    then (new_price - prev_price) / prev_price * 100.0
                end
            )
        ), 2)                                                   as avg_abs_change_pct,
        round(max(
            case
                when prev_price is not null and new_price <> prev_price and prev_price > 0
                then (new_price - prev_price) / prev_price * 100.0
            end
        ), 2)                                                   as max_increase_pct,
        round(min(
            case
                when prev_price is not null and new_price <> prev_price and prev_price > 0
                then (new_price - prev_price) / prev_price * 100.0
            end
        ), 2)                                                   as max_decrease_pct
    from src
    group by category

),

per_sku as (

    select
        category,
        product_id,
        max(case when rn = 1 then new_price end) as first_price,
        max(case when rn = n then new_price end) as last_price,
        count(*) filter (
            where prev_price is not null and new_price <> prev_price
        )                                        as change_count
    from src
    group by category, product_id

),

expected_net as (

    select
        category,
        count(*) filter (where change_count > 0) as sku_changed_count,
        round(avg(
            case
                when first_price > 0
                then (last_price - first_price) / first_price * 100.0
            end
        ), 2)                                    as avg_net_change_pct
    from per_sku
    group by category

),

joined as (

    select
        coalesce(m.category, e.category) as category,
        m.category is not null           as in_mart,
        e.category is not null           as in_staging,
        m.sku_count,
        m.sku_changed_count,
        m.change_count,
        m.price_increase_count,
        m.price_decrease_count,
        m.avg_abs_change_pct,
        m.max_increase_pct,
        m.max_decrease_pct,
        m.avg_net_change_pct,
        m.unchanged_record_count,
        m.recorded_row_count,
        m.first_change_date,
        m.last_change_date,
        e.sku_count                      as exp_sku_count,
        e.recorded_row_count             as exp_recorded_row_count,
        e.unchanged_record_count         as exp_unchanged_record_count,
        e.change_count                   as exp_change_count,
        e.price_increase_count           as exp_price_increase_count,
        e.price_decrease_count           as exp_price_decrease_count,
        e.avg_abs_change_pct             as exp_avg_abs_change_pct,
        e.max_increase_pct               as exp_max_increase_pct,
        e.max_decrease_pct               as exp_max_decrease_pct,
        e.first_change_date              as exp_first_change_date,
        e.last_change_date               as exp_last_change_date,
        n.sku_changed_count              as exp_sku_changed_count,
        n.avg_net_change_pct             as exp_avg_net_change_pct
    from mart m
    full outer join expected e on e.category = m.category
    left join expected_net n on n.category = coalesce(m.category, e.category)

)

-- 1 + 2. Key sets and every measure, per category.
select
    category,
    concat_ws('; ',
        case when not in_staging then 'category in mart without staging rows' end,
        case when not in_mart then 'category in staging missing from mart' end,
        case when in_mart and in_staging and sku_count is distinct from exp_sku_count
            then 'sku_count' end,
        case when in_mart and in_staging and sku_changed_count is distinct from exp_sku_changed_count
            then 'sku_changed_count' end,
        case when in_mart and in_staging and change_count is distinct from exp_change_count
            then 'change_count' end,
        case when in_mart and in_staging and price_increase_count is distinct from exp_price_increase_count
            then 'price_increase_count' end,
        case when in_mart and in_staging and price_decrease_count is distinct from exp_price_decrease_count
            then 'price_decrease_count' end,
        case when in_mart and in_staging and avg_abs_change_pct is distinct from exp_avg_abs_change_pct
            then 'avg_abs_change_pct' end,
        case when in_mart and in_staging and max_increase_pct is distinct from exp_max_increase_pct
            then 'max_increase_pct' end,
        case when in_mart and in_staging and max_decrease_pct is distinct from exp_max_decrease_pct
            then 'max_decrease_pct' end,
        case when in_mart and in_staging and avg_net_change_pct is distinct from exp_avg_net_change_pct
            then 'avg_net_change_pct' end,
        case when in_mart and in_staging and unchanged_record_count is distinct from exp_unchanged_record_count
            then 'unchanged_record_count' end,
        case when in_mart and in_staging and recorded_row_count is distinct from exp_recorded_row_count
            then 'recorded_row_count' end,
        case when in_mart and in_staging and first_change_date is distinct from exp_first_change_date
            then 'first_change_date' end,
        case when in_mart and in_staging and last_change_date is distinct from exp_last_change_date
            then 'last_change_date' end,
        -- 3. Identities.
        case when in_mart and price_increase_count + price_decrease_count <> change_count
            then 'increase+decrease != change_count' end,
        case when in_mart and recorded_row_count <> sku_count + change_count + unchanged_record_count
            then 'recorded_row_count != sku_count + change_count + unchanged_record_count' end,
        case when in_mart and sku_changed_count > sku_count
            then 'sku_changed_count > sku_count' end,
        case when in_mart and recorded_row_count <= 0
            then 'recorded_row_count <= 0' end,
        -- 4. NULL contract.
        case when in_mart and change_count = 0 and (
                avg_abs_change_pct is not null or max_increase_pct is not null
                or max_decrease_pct is not null)
            then 'step measures published on a category with no change events' end,
        case when in_mart and change_count > 0 and (
                avg_abs_change_pct is null or max_increase_pct is null
                or max_decrease_pct is null)
            then 'step measures NULL on a category with change events' end,
        case when in_mart and sku_count > 0 and avg_net_change_pct is null
            then 'avg_net_change_pct NULL with SKUs present' end
    ) as problems
from joined
where not (in_mart and in_staging)
   or sku_count is distinct from exp_sku_count
   or sku_changed_count is distinct from exp_sku_changed_count
   or change_count is distinct from exp_change_count
   or price_increase_count is distinct from exp_price_increase_count
   or price_decrease_count is distinct from exp_price_decrease_count
   or avg_abs_change_pct is distinct from exp_avg_abs_change_pct
   or max_increase_pct is distinct from exp_max_increase_pct
   or max_decrease_pct is distinct from exp_max_decrease_pct
   or avg_net_change_pct is distinct from exp_avg_net_change_pct
   or unchanged_record_count is distinct from exp_unchanged_record_count
   or recorded_row_count is distinct from exp_recorded_row_count
   or first_change_date is distinct from exp_first_change_date
   or last_change_date is distinct from exp_last_change_date
   or price_increase_count + price_decrease_count <> change_count
   or recorded_row_count <> sku_count + change_count + unchanged_record_count
   or sku_changed_count > sku_count
   or recorded_row_count <= 0
   or (change_count = 0 and (
           avg_abs_change_pct is not null or max_increase_pct is not null
           or max_decrease_pct is not null))
   or (change_count > 0 and (
           avg_abs_change_pct is null or max_increase_pct is null
           or max_decrease_pct is null))
   or (sku_count > 0 and avg_net_change_pct is null)

union all

-- 5. Degraded slot: no staging rows must mean no mart rows.
select
    '(mart)' as category,
    'mart_category_price_changes has rows while stg_pos_price_history is empty' as problems
from (select 1) one
where (select count(*) from {{ ref('stg_pos_price_history') }}) = 0
  and (select count(*) from {{ ref('mart_category_price_changes') }}) > 0
