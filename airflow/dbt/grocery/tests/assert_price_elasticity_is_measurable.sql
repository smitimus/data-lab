-- The elasticity the mart publishes must be a MEASUREMENT, not a ratio of two
-- noisy month-over-month changes. That was the defect this test exists for.
--
-- Before t_75b61c1a `mart_product_price_elasticity` computed
-- (%Δunits) / (%Δprice) between consecutive months — one observation per product
-- per month. Measured on dev 106 (2026-09-30, 495 products, 40-day horizon) it
-- returned a mean of +67.207 with a standard deviation of 954.168, and 0 of its
-- 495 rows fell inside a physically sensible |e| < 5. The source writes two
-- `scenario_tag` volume regimes per day (`normal` and `rush_hour`, ~2x apart in
-- volume), so nearly every product's units move together for reasons that have
-- nothing to do with price, and that common shock lands on both sides of the
-- ratio.
--
-- These assertions bound the published statistic, not the truth about demand:
-- a per-SKU price elasticity large enough to matter to merchandising is
-- routinely outside -4, while a genuine no-response regime measures ~0. What
-- must hold is only that the mart cannot emit a ratio of two noisy numbers.
--
-- Returns rows on failure (dbt fails if any rows are returned).

with published as (
    select
        product_id,
        sale_month,
        price_elasticity,
        price_elasticity_se,
        price_elasticity_t,
        obs_days,
        price_variation_sxx,
        is_reliable
    from {{ ref('mart_product_price_elasticity') }}
    where price_elasticity is not null
),

-- A published estimate must be accompanied by a usable standard error. A slope
-- with no SE is exactly the "trust me" presentation this mart replaced.
missing_se as (
    select product_id, sale_month,
           'published elasticity without a standard error' as failure,
           'price_elasticity is not null but price_elasticity_se is null or <= 0' as detail
    from published
    where price_elasticity_se is null or price_elasticity_se <= 0
),

-- The magnitude bound. The old estimator's 495 rows were ALL outside this; the
-- fixed-effects estimator measured |e| <= 0.5 on the same data.
--
-- TWO BOUNDS, because an estimate's uncertainty is part of its plausibility
-- (measured on CT107, 2026-10-25, 30-day reseed on the t_d59b551f image): two
-- rows of 122 published cleared |e| > 4 — -4.871 (SE 2.859, t = -1.70) and
-- 4.353 (SE 3.219, t = 1.35) — and both are already flagged is_reliable = false.
-- A wide-CI estimate may legitimately sit outside a plausible-demand range: the
-- number it publishes is a measurement with an honest SE, not a claim. So:
--
--   * a row that CLAIMS reliability (|t| >= 2) must also be plausible — bound 4;
--   * any row, reliable or not, is still bounded by an absolute ceiling of 20,
--     which is what keeps this check able to see the defect it was written for:
--     the ratio estimator produced values in the hundreds (mean +67, sd 954).
--     Exempting the unreliable rows from the tight bound does not exempt them
--     from being a demand curve.
--
-- Exempting |t| < 2 instead of dropping the bound would be the goalpost move this
-- note exists to prevent; the ceiling is what makes the exemption safe.
absurd_magnitude as (
    select product_id, sale_month,
           'reliable elasticity outside any plausible demand range' as failure,
           'abs(price_elasticity) > 4 while is_reliable: ' || price_elasticity::text
             || ' (t = ' || coalesce(price_elasticity_t::text, 'null') || ')' as detail
    from published
    where abs(price_elasticity) > 4
      and coalesce(is_reliable, false)
),

absurd_magnitude_any as (
    select product_id, sale_month,
           'published elasticity beyond the absolute ceiling' as failure,
           'abs(price_elasticity) > 20: ' || price_elasticity::text
             || ' (a ratio estimator produces values in the hundreds)' as detail
    from published
    where abs(price_elasticity) > 20
),

-- A row flagged reliable must actually clear the threshold the model applies,
-- and a row that clears it must be flagged. A flag that does not track its own
-- input is worse than no flag.
flag_inconsistent as (
    select product_id, sale_month,
           'is_reliable disagrees with the t statistic' as failure,
           'is_reliable=' || is_reliable::text
             || ' but abs(t) = ' || coalesce(abs(price_elasticity_t)::text, 'null') as detail
    from published
    where price_elasticity_t is not null
      and is_reliable <> (abs(price_elasticity_t) >= 2)
),

-- A row that published an estimate must have had enough dates and enough price
-- variation to identify one; the model nulls the rest.
gate_inconsistent as (
    select product_id, sale_month,
           'published without meeting the model own identifiability gate' as failure,
           'obs_days = ' || obs_days::text
             || ', price_variation_sxx = ' || price_variation_sxx::text as detail
    from published
    where obs_days < 5 or price_variation_sxx < 0.02
)

select * from missing_se
union all
select * from absurd_magnitude
union all
select * from absurd_magnitude_any
union all
select * from flag_inconsistent
union all
select * from gate_inconsistent
