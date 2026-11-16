{{ config(severity='error', tags=['post_marts']) }}

-- assert_promoted_price_is_a_reference_discount
--
-- WHY THIS EXISTS (data-lab t_8686afda, source verisim c0e1da4 / PR #29)
-- `pricing.ad_items.promoted_price` is now
--     reference_price * (1 - discount_pct)
-- — a published discount off the SKU's everyday shelf price, identical whether the
-- ad was materialised live, by a backfill, or by a gap-fill months later. Before
-- c0e1da4 it was `current_price * (1 - discount_pct)` at materialisation time,
-- against a shelf price that ran away from its pivot: measured on test/107,
-- `promoted_price / reference_price` reaches 36.08 on an ad whose own week's shelf
-- price was a fraction of that.
--
-- mart_promotion_effectiveness filters those rows out with
-- `ad_item_reference_basis` (macros/ad_item_reference_basis.sql) and publishes the
-- surviving discount as `promoted_price_ratio` / `promoted_vs_reference_pct`.
-- This file pins the two properties that make that column mean what it says:
--
--   1. on every published ad row, promoted_price_ratio IS 1 - discount_pct/100
--      (the source's guarantee, checked where a consumer can see it — not just
--      trusted from the source's own test suite);
--   2. promoted_price_ratio is non-NULL on ad rows and NULL on off-ad rows, so a
--      "discount" column can never appear on a row that has no ad.
--
-- Vacuous-safe: a slot with no ads returns no rows and passes. A slot whose ads
-- are ALL pre-fix returns no rows either — the exclusion is the repair, not a
-- defect this test reports; what it reports is a row that got THROUGH the
-- exclusion while failing the identity, which is the failure mode that would make
-- the published discount a lie.
--
-- Tolerance is a cent on the MONEY, not a share of the ratio: the source rounds
-- price and discount to 2 dp, so `reference * (1 - d)` and `promoted` can differ
-- by half a cent. Comparing the ratio instead was the first attempt and it is
-- wrong at the bottom of the catalogue — measured on dev/106, a $0.72 SKU at a
-- 30% tier has promoted $0.50 against an exact $0.504, and that half-cent of
-- rounding is 0.0056 of the RATIO, larger than any share that still leaves a
-- 10% basis error visible on an expensive SKU. Both sides are published here
-- (`promoted_price`, `avg_shelf_price`), so the comparison is done in dollars:
-- 0.011 passes a half-cent rounding and cannot hide a tier-sized error.
--
-- Returns rows on failure (dbt fails if any rows are returned).

with published as (
    select
        ad_week_start,
        ad_week_end,
        ad_name,
        product_id,
        is_ad_item,
        nullif(discount_pct, '')::numeric        as discount_pct_num,
        nullif(promoted_price, '')::numeric      as promoted_price_num,
        avg_shelf_price,
        promoted_price_ratio,
        promoted_vs_reference_pct
    from {{ ref('mart_promotion_effectiveness') }}
),

ad_row_missing_discount as (
    select ad_week_start, ad_week_end, ad_name, product_id,
           'ad row published without a promoted_price_ratio' as failure,
           'discount_pct = ' || coalesce(discount_pct_num::text, 'null')
             || ', promoted_price = ' || coalesce(promoted_price_num::text, 'null') as detail
    from published
    where is_ad_item
      and (promoted_price_ratio is null or discount_pct_num is null)
),

ad_row_off_its_own_discount as (
    select ad_week_start, ad_week_end, ad_name, product_id,
           'advertised price is not reference_price * (1 - discount_pct)' as failure,
           'promoted_price = ' || promoted_price_num::text
             || ' but reference_price * (1 - ' || discount_pct_num::text || '/100) = '
             || round((avg_shelf_price * (1 - discount_pct_num / 100))::numeric, 4)::text
             || ' (ratio ' || promoted_price_ratio::text || ')' as detail
    from published
    where is_ad_item
      and promoted_price_num is not null
      and discount_pct_num is not null
      and avg_shelf_price is not null
      and abs(promoted_price_num - avg_shelf_price * (1 - discount_pct_num / 100)) > 0.011
),

off_ad_row_carrying_a_discount as (
    select ad_week_start, ad_week_end, ad_name, product_id,
           'off-ad row carries a promoted_price_ratio' as failure,
           'ratio = ' || promoted_price_ratio::text as detail
    from published
    where not is_ad_item
      and promoted_price_ratio is not null
)

select * from ad_row_missing_discount
union all
select * from ad_row_off_its_own_discount
union all
select * from off_ad_row_carrying_a_discount
