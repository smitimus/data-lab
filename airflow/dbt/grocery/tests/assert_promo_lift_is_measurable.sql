{{ config(severity='error', tags=['post_marts']) }}
-- The flag's threshold is the SAME var the mart reads (dbt_project.yml,
-- `promotion_reliability_t`). It used to be a literal 2 below, which meant the
-- constant lived in two files and only one of them moved when it changed
-- (t_af72c6c5, the pattern t_876908f7 established for the elasticity mart).
{% set reliability_t_threshold = var('promotion_reliability_t', 2.0) %}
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
-- WHAT THE FLAG DOES NOT CLAIM (t_af72c6c5)
-- ----------------------------------------
-- `is_reliable` is an unadjusted per-row `abs(t) >= promotion_reliability_t`
-- predicate over a PER-PRODUCT statistic. `promo_lift_t` is one coefficient per
-- product repeated on that product's four ad-week rows, so the independent
-- number of tests is the products carrying a t (72 on dev/106, 79 on test/107),
-- not the rows (288 / 316). Measured 2026-11-29: dev/106 flagged 7 products (28
-- rows) against 3.6 expected by chance, test/107 flagged 4 products (16 rows)
-- against 3.95 — so about half of dev's and all four of test's flagged products
-- are what a 5% per-test null predicts. Correcting for multiplicity was measured
-- and rejected: Bonferroni over m = 72 / 79 needs |t| >= 3.868 .. 4.043 / 3.904
-- .. 4.177 and BH at q = 0.05 finds 0 discoveries, against maxima of 3.4807 and
-- 2.8521 — the column would become constant false. The rate is published in the
-- model header and in marts.yml instead, and this file only checks that the flag
-- tracks the constant.
--
-- Returns rows on failure (dbt fails if any rows are returned).
--
-- ci/tests/test_promotion_gate.py proves every arm FIRES against a fixed
-- fixture, and pins the FLAG boundary from both sides — aaaa0021 (t = 1.9999,
-- is_reliable false) and aaaa0022 (t = 2.0000, is_reliable true) — so moving
-- `promotion_reliability_t` is a deliberate edit that reddens the harness
-- instead of a quiet one two files might disagree about.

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

-- is_reliable must track the t statistic the model computes, AND the model's
-- other precondition on the flag: the product needs `min_off_ad_days` (3) off-ad
-- days, so a row whose lift was suppressed for that reason is correctly false
-- even when |t| clears the cut. The arm used to be `is_reliable <> (abs(t) >= 2)`
-- alone, which would have reported such a row as a FAILURE of the model — a
-- false red — the first time the source produced one. Measured 2026-11-29, both
-- slots: 0 rows carry a t with fewer than 3 off-ad days, so folding the
-- precondition in changed no published flag (dev/106 28 flags, test/107 16,
-- identical before and after).
--
-- This arm says nothing about multiplicity: `is_reliable` is a per-row predicate
-- over a PER-PRODUCT statistic (each product's t is repeated on its four ad-week
-- rows), and the mart's header plus marts.yml carry the measured rate.
flag_inconsistent as (
    select product_id,
           'is_reliable disagrees with the t statistic' as failure,
           'is_reliable=' || is_reliable::text
             || ' but abs(t) = ' || coalesce(abs(promo_lift_t)::text, 'null')
             || ' and promo_lift_vs_baseline_pct is '
             || case when promo_lift_vs_baseline_pct is null
                     then 'null (fewer than 3 off-ad days)' else 'not null' end
             as detail
    from mart
    where promo_lift_t is not null
      and is_reliable <> (promo_lift_vs_baseline_pct is not null
                          and abs(promo_lift_t) >= {{ reliability_t_threshold }})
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
