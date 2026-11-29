-- Product price elasticity: units sold vs. realised price, by product / month.
-- Grain: one row per (product_id, sale_month).
--
-- WHAT CHANGED (data-lab t_75b61c1a, source-side verisim t_08deeddf)
-- ---------------------------------------------------------------
-- This mart previously computed elasticity as the ratio of two month-over-month
-- percentage changes — one observation per product per month:
--
--     price_elasticity = (%Δunits) / (%Δprice)
--
-- Measured on the live EDW (dev 106, 495 products, 40-day horizon) that
-- estimator returns a mean of +67.2 with a standard deviation of 954 across its
-- 495 usable rows, and not one lands inside a physically sensible |e| < 5. A
-- ratio of two noisy quantities is not an elasticity: the source writes two
-- `scenario_tag` volume regimes per day (`normal` and `rush_hour`, ~2x apart in
-- volume), so almost every product's units move together for reasons that have
-- nothing to do with price, and that common shock lands in both sides of the
-- ratio.
--
-- It is now an ordinary least-squares slope of log units on log price over the
-- product's DAILY observations within the month, with two fixed effects:
--
--     ln(units_it) = alpha_i (product) + gamma_t (date) + beta * ln(price_it) + e_it
--     price_elasticity = beta
--
-- `int_price_elasticity_panel` builds that panel and applies the two-way
-- demeaning; the algebra and the measurements are in its header. Removing the
-- date effect collapses the residual sd of ln(units) from 1.4570 to 0.1591,
-- which is the whole difference between noise and a measurable coefficient.
--
-- TWO INDEPENDENT DEFECTS FOUND AND FIXED HERE
-- ------------------------------------------
-- 1. X-AXIS. The old mart read the price off `stg_pos_price_history` with a
--    "latest change on or before this day" lookup. That price agrees with what
--    the till actually charged on 0.52% of product-days (102 of 19,800; mean
--    absolute gap $1.54, mean relative gap 12.9%). `pos.price_history` holds the
--    SHELF price, and since t_08deeddf the till charges
--    `pricing.ad_items.promoted_price` on an ad week. The realised
--    units-weighted price in `int_pos_sales_enriched` is the price of record by
--    construction and needs no lookup.
-- 2. DENOMINATOR. `reference_price` cannot serve as the %Δprice baseline in a
--    per-product slope: ln(reference_price) is a per-product constant, so the
--    product fixed effect absorbs it entirely and the slope is identical
--    either way. The new columns are used where they do carry information —
--    `reference_price` becomes `avg_price_ratio` (the source's own
--    dimensionless `price_ratio`) and `unit_price_elasticity` becomes
--    `source_price_elasticity`, so a consumer can compare the measured slope
--    against the configured one instead of re-deriving anything.
--
-- HONESTY OF THE NUMBERS
-- ----------------------
-- WHAT THE ANCHORED WALK CHANGED (measured 2026-11-16, dev/106 reseeded on
-- verisim c0e1da4; 30-day seed, 2 monthly grains, 990 product-months).
--
-- The x-axis this model regresses on is the price the TILL charged, so the
-- source's price SHAPE decides how much identifying variation a month holds.
-- Before c0e1da4 the shelf price was a +1%-mean walk with no anchor: it moved
-- every SKU ~11 times a day and ran to 7.38x its pivot, so a month carried
-- dozens of price levels and almost every month cleared any variance gate.
-- The anchored walk changes a SKU about 2.14 times per 30 days in ~5% steps, so
-- a month now holds 2-4 price levels:
--
--   median within-month price_variation_sxx        0.0012   (0.02 was the gate)
--   p75 / p90 / p95                                0.0050 / 0.0577 / 0.167
--   product-months published at the old 0.02 floor 86 of 990, 14 reliable
--   product-months published at 0.005              197 of 990, 21 reliable
--
-- 0.02 therefore stopped being a floor and became a CEILING: a textbook single
-- mid-month 5% step measures 30 * 0.25 * (ln 1.05)^2 = 0.018, i.e. under it. The
-- band the old floor refused (0.005-0.02, 116 product-months) is not noise: it
-- has 3.7-3.9 distinct price levels per month and a 5.8% mean max/min spread —
-- a real two-or-three-level experiment. So the floor moved to 0.005 and the
-- concentration gate (0.5) and the |t| >= 2 reliability flag still decide what
-- is trustworthy. The published distribution at 0.005 is mean -0.80, sd 3.54,
-- median -0.45, p05/p95 -7.0/+5.3, min/max -13.5/+13.1 — wider than the old
-- floor's sd 1.35, which is the honest cost of admitting the noisier months.
--
-- WHAT THE NUMBERS CAN AND CANNOT SAY. On the reseeded slot the measured slope
-- has the right SIGN in aggregate — 125 of 197 published rows are negative, mean
-- -0.797 against the catalogue's configured mean of -0.501 — but it does not
-- recover the per-SKU configured elasticity: corr(measured, configured) = -0.00
-- over the 197 rows (0.06 over the 86 the old floor published), mean absolute
-- error 2.35. Treat a single row as a directional demand-response estimate with
-- its standard error attached, NOT as a validated per-SKU parameter. That is a
-- statement about this source's signal-to-noise at a 2-change month, not a
-- defect in the estimator: the marts' own `assert_price_elasticity_is_measurable`
-- bounds the estimator's construction, and no test here claims a demand value.
--
-- `price_elasticity` is null unless the month's panel can identify the slope:
-- at least `min_obs_days` dates for the product, enough within-month price
-- variation, AND — since t_6a1efd3c — no single day supplying more than
-- `max_single_day_variation_share` of that variation.
--
-- WHY THE CONCENTRATION GATE EXISTS. The first two gates count variation; they
-- do not ask WHERE it came from, and a month can clear them on one observation.
-- Measured on dev 106, 2026-11-15: product f6f73d55 sold at an identical price
-- on 14 of its 15 November days and at the ad price on the other one (2 units
-- against ~40), so 92% of `price_variation_sxx` came from that single day and
-- the fitted slope was +8.61 with a t of 6.19 — published as `is_reliable`.
-- Its October value for the same product was -1.23. Across the slot, 14 of 119
-- published estimates and 5 of the 19 flagged reliable had >90% of their
-- identifying variation in one day; every one of those is a one-observation
-- slope wearing a monthly label. The gate is a share rather than a variance
-- floor because the defect is not "the price barely moved", it is "one day is
-- doing all the work": 0.5 lets a genuine two-level experiment through (three
-- ad days out of fourteen measure ~0.26) and refuses a single-day one.
--
-- `price_elasticity_se` and `price_elasticity_t` describe the published
-- estimate and are NULL exactly where `price_elasticity` is (see the block
-- below), and `is_reliable` applies a fixed t threshold rather than leaving
-- "trust me" to the reader. A 10-day month legitimately produces a wider
-- standard error; that is reported, not hidden.
--
-- WHAT `is_reliable` IS, AND WHAT IT IS NOT (t_876908f7)
-- -----------------------------------------------------
-- It is a PER-ROW test: abs(t) >= `elasticity_reliability_t` (dbt_project.yml,
-- 2.0), applied to each published row on its own. It is NOT a family-wise or
-- false-discovery-controlled statement, and over a build of m published rows it
-- cannot be one: at a 5% two-sided per-row level the expected number of flags
-- that are noise is about 0.05 * m. Measured 2026-11-29, both slots:
--
--   slot        published rows   is_reliable = true   expected by chance (0.05*m)
--   dev/106          270                28                    13.5
--   test/107         259                20                    12.95
--
-- The cut is also df-blind, and at these dfs |t| >= 2 is not a 5% test at all:
-- the two-sided tail at t = 2 is 0.056 at df 26 but 0.139 at df 3, and dev
-- publishes 6 rows that clear 2 while sitting BELOW their own 5% critical value
-- (2.056 at df 26 .. 3.182 at df 3).
--
-- CORRECTING FOR MULTIPLICITY WAS MEASURED AND REJECTED. On that same day every
-- flagged row on BOTH slots had |t| < 3.6 (max 3.479 on dev, 3.582 on test/107),
-- so a Bonferroni cut (|t| >= 4.35 at df 26, 4.57 at df 20 — 3.9 is the normal
-- quantile, the t quantile is larger) and Benjamini-Hochberg at q = 0.05 both
-- flag ZERO of the 270 / 259 published rows. A corrected threshold would not
-- make the column precise; it would make it constant false, and it would be a
-- property of the build's m rather than of the row, so a row could lose its flag
-- because an unrelated product's month entered the build. So the flag stays as
-- it is and the RATE is what gets published (here and in marts.yml).
-- A consumer that needs error control should compute a p-value from the two
-- published columns `price_elasticity_t` and `df_units` and apply its own
-- multiplicity rule; that is why both are projected — and only on rows that
-- carry an estimate (see the block below).
--
-- WHY `price_elasticity_t` / `price_elasticity_se` ARE NULL WHERE THE GATE
-- REFUSES THE ESTIMATE (t_948c53ff)
-- -----------------------------------------------------------------------
-- Until t_948c53ff the two columns were computed from the raw slope and its
-- standard error WITHOUT the identifiability gate, so a month the mart declined
-- to estimate still carried a t statistic. Measured 2026-11-29, both slots
-- (990 product-months each, 270 / 259 of them carrying an estimate):
--
--   slot        suppressed rows   carried t/se   |t| >= 2   at df = 1   max |t|
--   dev/106            720             720          45         12      212.7348
--   test/107           731             510         285        274   8.6266e15
--
-- (221 of test/107's suppressed rows already carried no t: their residual was
-- exactly zero, so the SE was undefined — the honest half of the same rule.)
-- On dev the worst row is product 9f7bf95c / 2026-10-01: 2 observed dates, 93%
-- of the price variation in one day, t = -212.73. On test/107, 274 of the 285
-- |t| >= 2 rows sit at df = 1, where the SE is the ratio of a near-zero
-- residual to the two-effect partialling and the t is a rounding remnant with
-- no sampling distribution behind it.
--
-- A t only means something beside the estimate it divides. The gate nulls the
-- slope because the month cannot identify it, so pairing `price_elasticity_t`
-- with `df_units` produced p ~ 0 on those 720 / 510 rows for a slope this mart
-- itself refused to publish — which is exactly the pairing the column docs
-- invite. Both columns are therefore gated together with the estimate: one
-- gate (`identifiable`), three readers. `is_reliable` is unchanged — it was,
-- and still is, false on every one of those rows.

{{
    config(
        materialized='table'
    )
}}

-- Panel settings. These are the two ways this estimator can be unidentifiable,
-- stated as defaults rather than numbers read off this dataset: a product with
-- one date in the month has no within-month slope, and a product whose price
-- did not move within the month has no variation to regress on.
{% set min_obs_days = 5 %}
-- RECALIBRATED 2026-11-16 (t_8686afda) from 0.02 to 0.005 — see the header's
-- "WHAT THE ANCHORED WALK CHANGED" block. 0.02 was a ceiling, not a floor, for
-- the new price shape: the source now changes a SKU ~2.14 times per 30 days in
-- steps of about 5%, so a textbook single mid-month step puts
-- price_variation_sxx at 30 * 0.25 * (ln 1.05)^2 = 0.018 and the gate refused
-- it. Measured on dev/106: the 0.02 floor published 86 of 990 product-months,
-- 0.005 publishes 197.
{% set min_price_variation_sxx = 0.005 %}
-- A share, not a level: the largest single day's contribution to
-- price_variation_sxx may not exceed this. See the header.
{% set max_single_day_variation_share = 0.5 %}
-- The |t| cut is a VAR, not a local set: the singular test
-- `assert_price_elasticity_is_measurable` asserts `is_reliable` tracks this same
-- number, and hardcoding 2.0 in both files was two places to drift from one
-- another. See dbt_project.yml for why it stays 2.0 and what is published about
-- its false-discovery rate instead.
{% set reliability_t_threshold = var('elasticity_reliability_t', 2.0) %}

with panel as (
    select * from {{ ref('int_price_elasticity_panel') }}
),

products as (
    select
        product_id,
        product_name,
        category,
        reference_price,
        unit_price_elasticity
    from {{ ref('stg_pos_products') }}
),

-- Slope per product per month. With both effects partialled out the normal
-- equations collapse to sums over dy, dx and dx*dx, so this is exact OLS rather
-- than an approximation of it.
per_product as (
    select
        product_id,
        sale_month,
        count(*)                                   as obs_days,
        -- Degrees of freedom: dates, less the two effects that were partialled
        -- out (product, date), less the slope itself. Computed HERE, over the
        -- panel, because `count(*)` is an aggregate and cannot be combined with
        -- the per-group columns further down in the same select list.
        greatest(count(*) - 3, 1)                  as df_units,
        sum(day_units)                             as units_sold,
        sum(day_revenue)                           as revenue,
        sum(day_units * day_paid_price)
            / nullif(sum(day_units), 0)            as effective_price,
        sum(dx_price * dx_price)                   as price_variation_sxx,
        -- The largest single day's contribution to that variation. Divided by
        -- price_variation_sxx below to give the share the gate reads.
        max(dx_price * dx_price)                    as max_day_price_variation,
        sum(dx_price * dy_units)                   as price_units_covar,
        sum(dy_units * dy_units)                   as units_variation_syy
    from panel
    group by product_id, sale_month
),

coefficients as (
    select
        product_id,
        sale_month,
        obs_days,
        df_units,
        units_sold,
        round(revenue, 2)                          as revenue,
        round(effective_price, 4)                  as effective_price,
        price_variation_sxx,
        case when price_variation_sxx > 0
             then max_day_price_variation / price_variation_sxx
        end                                        as price_variation_max_day_share,
        case when price_variation_sxx > 0
             then price_units_covar / price_variation_sxx
        end                                        as raw_slope,
        -- Residual sum of squares = syy - sxy^2/sxx, floored at 0 so a perfect
        -- fit reports a standard error of 0 instead of dividing by zero.
        case when price_variation_sxx > 0
             then greatest(units_variation_syy
                           - power(price_units_covar, 2) / price_variation_sxx, 0)
        end                                        as units_residual_ss,
        -- The identifiability gate, evaluated ONCE (t_948c53ff). The estimate,
        -- its standard error and its t all read this column, so the three can
        -- never disagree about which rows were identified. It is written from
        -- the aggregates rather than from the `price_variation_max_day_share`
        -- alias above, because Postgres does not expose a SELECT-list alias to
        -- a sibling expression.
        (obs_days >= {{ min_obs_days }}
         and price_variation_sxx >= {{ min_price_variation_sxx }}
         and coalesce(max_day_price_variation
                      / nullif(price_variation_sxx, 0), 1)
             <= {{ max_single_day_variation_share }})  as identifiable
    from per_product
),

final as (
    select
        c.product_id,
        c.sale_month,
        c.obs_days,
        c.units_sold,
        c.revenue,
        c.effective_price,
        p.product_name,
        p.category,
        p.reference_price,
        p.unit_price_elasticity                   as source_price_elasticity,
        c.price_variation_sxx,
        c.price_variation_max_day_share,
        c.df_units,
        c.identifiable,
        round(c.raw_slope, 4)                      as price_elasticity_raw,
        case
            when c.identifiable
             and c.raw_slope is not null and c.df_units > 0
             and c.units_residual_ss > 0
            then round(
                sqrt(c.units_residual_ss
                     / (c.df_units * c.price_variation_sxx)), 4
            )
        end                                       as price_elasticity_se,
        case
            when c.identifiable
             and c.raw_slope is not null
             and c.df_units > 0 and c.units_residual_ss > 0
             and c.price_variation_sxx > 0
            then round(
                c.raw_slope
                / sqrt(c.units_residual_ss
                       / (c.df_units * c.price_variation_sxx)), 4
            )
        end                                       as price_elasticity_t,
        -- Where the source's own dimensionless x belongs: the mean ratio of the
        -- realised price to the reference price over the month.
        case when p.reference_price > 0 and c.effective_price is not null
             then round(c.effective_price / p.reference_price, 4)
        end                                        as avg_price_ratio
    from coefficients c
    left join products p on p.product_id = c.product_id
)

select
    product_id,
    sale_month,
    product_name,
    category,
    obs_days,
    units_sold,
    revenue,
    effective_price,
    reference_price,
    source_price_elasticity,
    avg_price_ratio,
    -- Nulled unless the panel could identify the slope at all: enough dates,
    -- enough price variation, and no single day carrying more than
    -- max_single_day_variation_share of that variation (a one-observation
    -- slope is not a monthly elasticity — see the header). `identifiable` is
    -- the ONE place that decision is made; `price_elasticity_se`,
    -- `price_elasticity_t` and `is_reliable` below read the same column
    -- (t_948c53ff).
    case when identifiable then price_elasticity_raw end as price_elasticity,
    price_elasticity_se,
    price_elasticity_t,
    price_variation_sxx,
    -- The share the gate above reads, published so a consumer can see WHY a
    -- month is null (or why the row it is looking at survived).
    round(price_variation_max_day_share, 4)       as price_variation_max_day_share,
    df_units,
    -- ... and flagged as trustworthy only when it is also distinguishable from
    -- zero at the stated t threshold.
    case when identifiable
          and price_elasticity_t is not null
          and abs(price_elasticity_t) >= {{ reliability_t_threshold }}
         then true
         else false
    end                                           as is_reliable
from final
order by product_id, sale_month
