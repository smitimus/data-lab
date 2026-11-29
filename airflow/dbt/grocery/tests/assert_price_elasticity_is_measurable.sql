{{ config(severity='error', tags=['post_marts']) }}
-- The flag's threshold is the SAME var the mart reads (dbt_project.yml,
-- `elasticity_reliability_t`). It used to be a literal 2 below, which meant the
-- constant lived in two files and only one of them moved when it changed.
{% set reliability_t_threshold = var('elasticity_reliability_t', 2.0) %}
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
-- THE CEILING MOVED FROM 20 TO 100 (t_5385e909, 2026-11-29)
-- --------------------------------------------------------
-- 20 was not a signature bound, it was the current maximum wearing one. Product
-- 462f0447 published -20.8921 for 2026-11-01 (26 obs, sxx 0.006358, max-day
-- share 0.1294, t = -2.24) and reddened `grocery_complete_pipeline` on dev —
-- which also suppressed the whole `semantic.*` layer, because `serve` is a
-- TriggerDagRunOperator after `transform`. Measured to decide gate-vs-estimate:
--
--   fitted slope, published rows, dev/106        262 rows, max |e| 20.89, p99 18.35
--     (before this rebuild; after it 260 rows, max 20.36, p99 18.55)
--   fitted slope, published rows, test/107       252 rows, max |e| 13.53, p99 10.74
--   Cauchy-Schwarz reach |beta| <= sqrt(syy/sxx) of a PUBLISHED row — the bound
--     the estimator cannot exceed on a row the gate let through: p95 43.32,
--     max 66.38 (dev) and 52.94 (test/107)
--   the defect, re-measured on today's dev data  466 month pairs, mean +131.94,
--     (%Δunits / %Δprice, realised price)        sd 8,323.65, p25 |e| 147.84,
--                                                median 294.62, 387/466 (83%) > 100
--
-- So 20 sat BELOW the reach a published row can have (p95 Cauchy 43.32) and only
-- 4.5% above the largest slope either slot had published: it could not tell the
-- two distributions apart, and it fired on a legitimate fit. 100 sits in the gap
-- — above the largest algebraic reach of any PUBLISHED row on either slot (66.38
-- on dev, 52.94 on test/107) and below the defect's 25th percentile (147.84),
-- where 83% of the defect's rows still trip it. A gate-REFUSED month can carry a
-- much larger raw slope (145.8 on dev, 5,913.9 on 107: tiny sxx against a big
-- sxy) — the ceiling never sees those, because the gate nulls them, which is why
-- the bound above is the published set and not "every slope the estimator ever
-- computed". The assertion is `> 100` (strict), and the value lives in ONE place,
-- the `ceiling` CTE, so the predicate and the detail text cannot drift apart.
--
-- The disputed estimate was NOT the defect either: leave-one-day-out over its 26
-- November days moves it only between -24.21 and -13.53, so no single day
-- identifies it, and -20.89 is far inside that row's own Cauchy reach (49.31).
-- Its t of -2.24 is weak, and its interval is [-39.5, -2.3] — published with its
-- SE next to it, which is what `is_reliable` at |t| >= 2 was declared to mean.
-- Retuning that threshold after seeing this row would repeat the t_6a1efd3c
-- defect in the other direction.
--
-- WHAT THE FLAG DOES NOT CLAIM (t_876908f7)
-- ----------------------------------------
-- `is_reliable` is a PER-ROW |t| >= `elasticity_reliability_t` test. It is not a
-- family-wise statement and this arm cannot make it one: over m published rows
-- ~0.05 * m flags are noise at that per-row level (measured 2026-11-29: dev/106
-- 270 published / 28 flagged vs 13.5 expected, test/107 259 / 20 vs 12.95).
-- Correcting it for multiplicity was measured and rejected — every flagged row
-- on both slots had |t| < 3.6, so Bonferroni (>= 4.35) and BH at q = 0.05 flag
-- NOTHING — and the model's header plus marts.yml carry the rate instead. This
-- arm therefore checks only that the flag tracks the constant, which now lives
-- in ONE place, the `elasticity_reliability_t` var.
--
-- The arms below therefore check the estimator's construction, and nothing about
-- demand:
--   * a published estimate carries a usable standard error;
--   * the published number IS the panel's own OLS slope, recomputed here from
--     `int_price_elasticity_panel` — a different estimator substituted back into
--     the mart fails this arm on EVERY row, at any magnitude, which is the teeth
--     the ceiling alone cannot carry;
--   * a published estimate met the model's own identifiability gate (enough
--     dates, enough price variation, no single day doing the work);
--   * `is_reliable` agrees with the t statistic it claims to apply;
--   * no published estimate is beyond the ceiling that separates a fitted slope
--     from the old ratio estimator;
--   * a row the gate REFUSED carries no t or standard error, so the
--     `price_elasticity_t` + `df_units` p-value pairing the column docs invite
--     cannot be formed on a row with no estimate (t_948c53ff). Measured before
--     that fix, both slots: 720 dev / 510 test rows carried a t without an
--     estimate, |t| up to 8.6e15 at df = 1.
--
-- The price-variation floor moved to 0.005 in t_8686afda (the source's anchored
-- walk changes a SKU ~2.14 times per 30 days in ~5% steps, so a textbook single
-- mid-month step measures 0.018 — under the old 0.02). The constants below track
-- the model's defaults; the model's header carries the full measurement.
--
-- Returns rows on failure (dbt fails if any rows are returned), except the
-- identity arm, which selects only mismatches and therefore returns nothing when
-- the mart is honest.
--
-- ci/tests/test_price_elasticity_gate.py proves every arm FIRES, and pins the
-- 462f0447 / 2026-11-01 row inside the ceiling: run it after changing this file.
-- It also pins the FLAG boundary from both sides — aaaa0011 (t = 1.9999,
-- is_reliable false) and aaaa0012 (t = 2.0000, is_reliable true) — so moving
-- `elasticity_reliability_t` is a deliberate edit that reddens the harness
-- instead of a quiet one that two files might disagree about.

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

-- The one place the signature ceiling is written down. See the header: 100 is
-- the band between the largest fitted slope this estimator has produced on
-- either slot (60.90, a gate-refused month) and the defect's p25 (147.84).
ceiling as (
    select 100::numeric as abs_ceiling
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
-- numbers. The old estimator's signature is values in the hundreds — its 25th
-- percentile alone was 147.84 when re-measured on dev — while no fitted slope
-- has exceeded 60.90 on either slot. See the header for the full measurement.
absurd_magnitude as (
    select p.product_id, p.sale_month,
           'published elasticity beyond the absolute ceiling' as failure,
           'abs(price_elasticity) > ' || c.abs_ceiling::text || ': '
             || p.price_elasticity::text
             || ' (a ratio estimator produces values in the hundreds)' as detail
    from published p
    cross join ceiling c
    where abs(p.price_elasticity) > c.abs_ceiling
),

-- The published number must BE the panel's OLS slope. Magnitude alone is a
-- proxy: it cannot tell a substituted estimator from a genuinely elastic product,
-- and every threshold on it is either too tight for a real fit or loose enough to
-- let a modest ratio through. Recomputing beta = sum(dx*dy) / sum(dx*dx) from
-- `int_price_elasticity_panel` is exact (the model publishes round(raw_slope, 4)
-- of these same sums), so the original defect — a different formula in the mart —
-- fails on every row it touches. A published row with no panel row behind it at
-- all is the same defect wearing a JOIN: that is a LEFT JOIN below, not an inner
-- one, so it cannot escape by not matching. The mart must not be rebuilt between
-- the two; both are built in the same `run_marts` invocation.
not_the_panel_slope as (
    select p.product_id, p.sale_month,
           'published elasticity is not the panel OLS slope' as failure,
           'mart = ' || p.price_elasticity::text
             || ', panel = '
             || coalesce(round(g.panel_slope, 4)::text, 'no panel row') as detail
    from published p
    left join (
        select product_id,
               sale_month,
               sum(dx_price * dy_units) / nullif(sum(dx_price * dx_price), 0) as panel_slope
        from {{ ref('int_price_elasticity_panel') }}
        group by product_id, sale_month
    ) g
      on g.product_id = p.product_id
     and g.sale_month = p.sale_month
    where g.panel_slope is null
      -- half a unit in the last published place: the mart rounds to 4 decimals
       or abs(p.price_elasticity - g.panel_slope) > 0.00005
),

-- A row flagged reliable must actually clear the threshold the model applies,
-- and a row that clears it must be flagged. A flag that does not track its own
-- input is worse than no flag. Both sides read `elasticity_reliability_t` from
-- dbt_project.yml — one constant, not two literals (t_876908f7).
--
-- This arm says nothing about multiplicity: `is_reliable` is a per-row test, and
-- the model's header carries the measured false-discovery rate (0.05 * m).
flag_inconsistent as (
    select product_id, sale_month,
           'is_reliable disagrees with the t statistic' as failure,
           'is_reliable=' || is_reliable::text
             || ' but abs(t) = ' || coalesce(abs(price_elasticity_t)::text, 'null') as detail
    from published
    where price_elasticity_t is not null
      and is_reliable <> (abs(price_elasticity_t) >= {{ reliability_t_threshold }})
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
),

-- A statistic must not outlive the estimate it describes (t_948c53ff). The
-- columns are documented as `price_elasticity / price_elasticity_se` and as the
-- input a reader pairs with `df_units` to get a p-value; on a row where the
-- mart declined to estimate a slope, a t is a number with no slope behind it —
-- and at df = 1 it was measured up to 8.6e15, a rounding remnant of a near-zero
-- residual. This arm reads the mart directly (the `published` CTE above is
-- filtered to rows WITH an estimate, which is exactly the set that must not
-- contain this defect).
statistic_without_estimate as (
    select product_id, sale_month,
           'statistic published without its estimate' as failure,
           'price_elasticity is null but price_elasticity_t = '
             || coalesce(price_elasticity_t::text, 'null')
             || ', price_elasticity_se = '
             || coalesce(price_elasticity_se::text, 'null') as detail
    from {{ ref('mart_product_price_elasticity') }}
    where price_elasticity is null
      and (price_elasticity_t is not null or price_elasticity_se is not null)
)

select * from missing_se
union all
select * from absurd_magnitude
union all
select * from not_the_panel_slope
union all
select * from flag_inconsistent
union all
select * from gate_inconsistent
union all
select * from statistic_without_estimate
