{{ config(severity='error', tags=['post_marts']) }}
-- post_marts: refs a mart, so it must run AFTER run_marts (dbt_test_staging
-- excludes the tag; dbt_test_marts selects it). Untagged, the ones that also
-- ref a staging model were pulled into the staging test task by indirect
-- selection and compared fresh staging against the previous mart build;
-- the rest were in no DAG selection at all. Found by t_bd653ceb.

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
-- ratio. A ratio of two noisy numbers is bounded by its SIGNATURE (values in the
-- hundreds), and that is what the absolute ceiling below still catches.
--
-- WHAT THIS TEST NO LONGER CLAIMS (t_6a1efd3c)
-- -------------------------------------------
-- It used to also require `abs(price_elasticity) <= 4` on every row flagged
-- `is_reliable`, on the theory that a statistically significant estimate must
-- also be a plausible demand response. Measurement falsified that: a per-SKU
-- price elasticity large enough to matter to merchandising is routinely outside
-- |e| = 4 — this file's own header said so while the assertion said otherwise.
-- On dev 106, 2026-11-15 a reliable -5.43 came from three ad-price days against
-- eleven shelf-price days (an 11% price swing with ~3x the units), which is a
-- real experiment, not noise. The bound was a claim about the world that the
-- data does not support, so it is gone rather than widened to a number that
-- would just be the current maximum in disguise.
--
-- What replaced it is the defect's actual shape. The estimator can publish a
-- slope that ONE day identifies: product f6f73d55 held an identical price on 14
-- of its 15 November days and cleared the identification gate on the single day
-- that differed — 92% of `price_variation_sxx` came from that day, the slope was
-- +8.61 with t = 6.19, and it was published as reliable while the same product's
-- October value was -1.23. Across the slot that affected 14 of 119 published
-- rows and 5 of 19 reliable ones. The model now refuses those months
-- (`price_variation_max_day_share <= 0.5`), and this test PINS that gate from
-- the outside: a published row whose identifying variation is dominated by one
-- day is a failure here, not a silent NULL upstream.
--
-- The arms below therefore check the estimator's internal consistency and its
-- signature, and nothing about demand:
--   * a published estimate carries a usable standard error;
--   * a published estimate met the model's own identifiability gate (enough
--     dates, enough price variation, no single day doing the work);
--   * `is_reliable` agrees with the t statistic it claims to apply;
--   * no published estimate is beyond the absolute ceiling that separates a
--     fitted slope from the old ratio estimator.
--
-- THE PRICE-VARIATION FLOOR MOVED TO 0.005 (t_8686afda, 2026-11-16)
-- ----------------------------------------------------------------
-- The gate this file pins was 0.02, chosen when the source's shelf price was an
-- unanchored walk that moved every SKU ~11 times a day. verisim c0e1da4 replaced
-- it with a mean-reverting walk that changes a SKU ~2.14 times per 30 days in
-- ~5% steps, so a month holds 2-4 price levels and the median within-month
-- price_variation_sxx is 0.0012 (dev/106, 990 product-months). A textbook single
-- mid-month 5% step measures 0.018 — under the old floor. Measured: 0.02
-- published 86 of 990 rows (14 reliable), 0.005 publishes 197 (21 reliable), and
-- the band between them is real experiments (3.7-3.9 distinct price levels,
-- 5.8% mean spread), not noise. The constant below tracks the model's default;
-- the model's header carries the full measurement.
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
        price_variation_max_day_share,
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

-- A published estimate must be a demand curve, not a ratio of two noisy
-- numbers. The old estimator produced a mean of +67 and a standard deviation of
-- 954; two orders of magnitude separate that from any fitted slope, so the
-- ceiling is what keeps this test able to see the defect it was written for
-- while leaving a genuine promotional response unbounded.
absurd_magnitude as (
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

-- A row that published an estimate must have had enough dates, enough price
-- variation AND enough spread in that variation to identify one. The last term
-- is the one-day defect above: the model nulls such months, so finding one here
-- means the gate was weakened or bypassed.
gate_inconsistent as (
    select product_id, sale_month,
           'published without meeting the model own identifiability gate' as failure,
           'obs_days = ' || obs_days::text
             || ', price_variation_sxx = ' || price_variation_sxx::text
             || ', max_day_share = ' || coalesce(price_variation_max_day_share::text, 'null') as detail
    from published
    where obs_days < 5
       or price_variation_sxx < 0.005
       or coalesce(price_variation_max_day_share, 1) > 0.5
)

select * from missing_se
union all
select * from absurd_magnitude
union all
select * from flag_inconsistent
union all
select * from gate_inconsistent
