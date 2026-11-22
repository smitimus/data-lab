{{ config(severity='error', tags=['post_marts']) }}
-- post_marts: refs a mart, so it must run AFTER run_marts (dbt_test_staging
-- excludes the tag; dbt_test_marts selects it). Untagged, the ones that also
-- ref a staging model were pulled into the staging test task by indirect
-- selection and compared fresh staging against the previous mart build;
-- the rest were in no DAG selection at all. Found by t_bd653ceb.

-- The promotion lift must be a MEASUREMENT of the ad, not of the calendar.
--
-- Before t_75b61c1a `mart_promotion_effectiveness` compared a product's on-ad
-- units to the average of its off-ad (week, discount_pct, promoted_price) rows.
-- Measured on dev 106 (2026-09-30) that produced +125.58% average lift across
-- the 149 ad rows. Holding the source's daily volume regime constant, the same
-- ad days measure +0.18%. The old number was reading which DAYS an ad week
-- happened to contain — the source writes two `scenario_tag` regimes per day
-- (`normal` / `rush_hour`) that differ by ~2x — not the discount.
--
-- The lift is now a dummy-variable coefficient with product and date effects
-- removed, and it is published with its own standard error and t statistic.
--
-- What these assertions bound is the DEFINITION, not the truth about promotion:
-- a real campaign can lift a SKU far more than 100%, and a slot whose source
-- has no price response legitimately measures ~0. What must hold is that the
-- lift cannot silently be a raw ratio against an unweighted average, and that
-- an absent comparison is NULL rather than a fabricated 0.
--
-- Returns rows on failure (dbt fails if any rows are returned).

with mart as (
    select
        product_id,
        is_ad_item,
        promo_lift_vs_baseline_pct,
        promo_lift_se,
        promo_lift_t,
        off_ad_days,
        on_ad_days,
        baseline_units_per_day,
        is_reliable
    from {{ ref('mart_promotion_effectiveness') }}
),

-- A product with no off-ad days has nothing to compare against. The old model
-- published a hard 0 there, which reads identically to a measured zero lift.
published_without_baseline as (
    select product_id,
           'lift published with no off-ad days to compare against' as failure,
           'off_ad_days = ' || coalesce(off_ad_days::text, 'null')
             || ', on_ad_days = ' || coalesce(on_ad_days::text, 'null') as detail
    from mart
    where promo_lift_vs_baseline_pct is not null
      and coalesce(off_ad_days, 0) < 3
),

-- A published lift must carry a standard error. Without one there is no way to
-- tell a measured 4% from a measured 400%.
missing_se as (
    select product_id,
           'published lift without a standard error' as failure,
           'promo_lift_se is null or <= 0' as detail
    from mart
    where promo_lift_vs_baseline_pct is not null
      and (promo_lift_se is null or promo_lift_se <= 0)
),

-- exp(beta)-1 cannot go below -100%: a coefficient below that would mean units
-- went negative. A value beyond it is arithmetic damage, not a promotion.
below_minus_100 as (
    select product_id,
           'lift below -100% is not a multiplicative lift' as failure,
           promo_lift_vs_baseline_pct::text as detail
    from mart
    where promo_lift_vs_baseline_pct < -100
),

-- is_reliable must track the t statistic the model computes.
flag_inconsistent as (
    select product_id,
           'is_reliable disagrees with the t statistic' as failure,
           'is_reliable=' || is_reliable::text
             || ' but abs(t) = ' || coalesce(abs(promo_lift_t)::text, 'null') as detail
    from mart
    where promo_lift_t is not null
      and is_reliable <> (abs(promo_lift_t) >= 2)
),

-- The off-ad baseline must exist wherever a lift is published; a NULL baseline
-- with a published lift means the comparison was never actually made.
lift_without_baseline as (
    select product_id,
           'lift published while baseline_units_per_day is null' as failure,
           coalesce(baseline_units_per_day::text, 'null') as detail
    from mart
    where promo_lift_vs_baseline_pct is not null
      and baseline_units_per_day is null
)

select * from published_without_baseline
union all
select * from missing_se
union all
select * from below_minus_100
union all
select * from flag_inconsistent
union all
select * from lift_without_baseline
