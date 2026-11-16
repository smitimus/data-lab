{{ config(severity='error', tags=['post_marts']) }}

-- assert_promotion_mart_matches_its_grain
--
-- WHY THIS EXISTS INSTEAD OF THE ROW-COUNT BAND IT RETIRES
-- marts.yml carried `expect_table_row_count_to_be_between` 1..200,000 on
-- mart_promotion_effectiveness. A ceiling on a fan-out mart cannot expire
-- gracefully: it is a constant chosen from a row count that grows with BOTH the
-- product catalog and the number of ad flights, so it goes stale in exactly the
-- way the two it replaced did (t_05fa0b73, t_a1870757) — and the failure mode is
-- the quiet one. Widening it to fit the current count would have passed a mart
-- whose rows are all orphans, because the count is exactly what an unfanned or
-- stale join produces. This test names the real invariant instead.
--
-- WHAT THE MART'S GRAIN IS, AND WHY IT IS CHECKABLE
-- marts.yml declares one row per
--   (ad_week_start, ad_week_end, ad_name, product_id, is_ad_item,
--    discount_pct, promoted_price)
-- and mart_promotion_effectiveness.sql:137 builds `weekly_summary` with
-- `where ad_week_start is not null` over exactly that group-by. So the grain is
-- not a description to be taken on trust: it is a set that can be recomputed
-- from the same inputs, and this asserts the mart's rows ARE that set.
--
-- The three join properties that make the recompute well-defined, each MEASURED
-- on CT107 2026-10-04 rather than assumed:
--
--   1. The ad flights TILE the calendar, they do not overlap. Measured: 5
--      windows, 2026-08-31..2026-10-04, zero pairwise overlaps. If two flights
--      ever overlapped, a sale date would match both and every line in the
--      overlap would fan out into two ad weeks — the mart would double-count
--      and this test would report the fan-out as a count mismatch. It would
--      still be caught, which is why the recompute needs no guard here.
--   2. `stg_pos_products.product_id` is unique (495 rows / 495 distinct), so
--      the mart's LEFT JOIN to the catalog cannot fan out a line into two
--      product rows. The `relationships` test on
--      stg_pricing_ad_items.product_id covers the ad side of the same join.
--   3. Every `stg_pos_transaction_items.product_id` resolves in the catalog
--      (495 of 495, zero unresolved), so the catalog LEFT JOIN is not silently
--      dropping product_name/category/reference_price on some lines.
--
-- BOTH DIRECTIONS ARE ASSERTED SEPARATELY
-- A single count-equality check cannot tell a stale generation from a fan-out,
-- and those are the two different defects here. So:
--   .in_source_not_in_mart  a grain key the source produces and the mart does
--                           not hold — a dropped ad week, the direction that
--                           makes the mart under-report promotion.
--   .in_mart_not_in_source  a grain key the mart holds that the source does not
--                           produce — a stale pre-purge generation or an
--                           overlap fan-out, the direction that makes it
--                           over-report.
-- Reported separately so a reader is told WHICH direction is wrong. Measured
-- healthy state on CT107: 2,475 source grain keys, 2,475 mart rows, 0 and 0.
--
-- ZERO ROWS ON AN EMPTY SOURCE, INCLUDING WHEN THE PROGRAMME IS EMPTY: both
-- directions are `not exists`, so a slot with no ads (0 source keys, 0 mart
-- rows) passes. The band this replaces had `min_value: 1` and so could only
-- notice that case as a failure.
--
-- THE GRAIN KEYS ARE COMPARED AS TEXT, DELIBERATELY
-- `stg_pricing_ad_items.discount_pct` and `.promoted_price` pass the source
-- through unchanged and `raw_pricing.*` is all text, so the mart stores them as
-- text (measured: `discount_pct text`, `promoted_price text` in the mart). The
-- keys are therefore compared with `is not distinct from` on the raw values
-- rather than on numeric casts, so that a future fix that TYPES these columns
-- in staging shows up as a deliberate change to this test rather than as a
-- silent mismatch. Numeric equality would also be wrong here for a different
-- reason: '10.00' and '10.0' are the same discount and different text.
--
-- `post_marts` tag: refs mart models, so this must run AFTER run_marts
-- (dbt_test_staging excludes the tag). Same contract as the sibling asserts.
--
-- Returns rows on failure (dbt fails if any rows are returned).

with source_grain as (
    -- The grain recomputed from the mart's own inputs, following
    -- mart_promotion_effectiveness.sql:137 (weekly_summary) step for step:
    -- lines inside an ad window, LEFT JOIN the ad item on (ad_id, product_id).
    select distinct
        wa.start_date                 as ad_week_start,
        wa.end_date                   as ad_week_end,
        wa.ad_name,
        ti.product_id,
        (ai.ad_item_id is not null)    as is_ad_item,
        ai.discount_pct,
        ai.promoted_price
    from {{ ref('stg_pricing_weekly_ads') }} wa
    join {{ ref('stg_pos_transactions') }} t
      on t.transaction_date between wa.start_date and wa.end_date
    join {{ ref('stg_pos_transaction_items') }} ti
      on ti.transaction_id = t.transaction_id
    left join {{ ref('stg_pricing_ad_items') }} ai
           on ai.ad_id      = wa.ad_id
          and ai.product_id = ti.product_id
    left join {{ ref('stg_pos_products') }} p
           on p.product_id = ti.product_id
    -- The SAME reference-basis predicate the mart applies
    -- (macros/ad_item_reference_basis.sql, t_8686afda): an ad item whose
    -- advertised price is not `reference_price * (1 - discount_pct)` is dropped
    -- from the mart, so the recomputed grain must drop it too or this test
    -- reports the exclusion as a missing row. Non-ad lines (ai is NULL) stay.
    where ai.ad_item_id is null
       or {{ ad_item_reference_basis('ai', 'p') }}
),

mart_grain as (
    select distinct
        ad_week_start,
        ad_week_end,
        ad_name,
        product_id,
        is_ad_item,
        discount_pct,
        promoted_price
    from {{ ref('mart_promotion_effectiveness') }}
),

in_source_not_in_mart as (
    select
        s.ad_week_start,
        s.ad_week_end,
        s.ad_name,
        s.product_id,
        s.is_ad_item,
        s.discount_pct,
        s.promoted_price,
        'grain key the source produces and the mart does not hold' as failure
    from source_grain s
    where not exists (
        select 1
        from mart_grain m
        where m.ad_week_start  = s.ad_week_start
          and m.ad_week_end    = s.ad_week_end
          and m.ad_name        = s.ad_name
          and m.product_id     = s.product_id
          and m.is_ad_item     = s.is_ad_item
          and m.discount_pct   is not distinct from s.discount_pct
          and m.promoted_price is not distinct from s.promoted_price
    )
),

in_mart_not_in_source as (
    select
        m.ad_week_start,
        m.ad_week_end,
        m.ad_name,
        m.product_id,
        m.is_ad_item,
        m.discount_pct,
        m.promoted_price,
        'grain key the mart holds that the source does not produce' as failure
    from mart_grain m
    where not exists (
        select 1
        from source_grain s
        where m.ad_week_start  = s.ad_week_start
          and m.ad_week_end    = s.ad_week_end
          and m.ad_name        = s.ad_name
          and m.product_id     = s.product_id
          and m.is_ad_item     = s.is_ad_item
          and m.discount_pct   is not distinct from s.discount_pct
          and m.promoted_price is not distinct from s.promoted_price
    )
)

select * from in_source_not_in_mart
union all
select * from in_mart_not_in_source