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
-- `price_elasticity` is null unless the month's panel can identify the slope:
-- at least `min_obs_days` dates for the product and enough within-month price
-- variation. `price_elasticity_se` and `price_elasticity_t` are published so a
-- consumer sees the uncertainty, and `is_reliable` applies a fixed t threshold
-- rather than leaving "trust me" to the reader. A 10-day month legitimately
-- produces a wider standard error; that is reported, not hidden.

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
{% set min_price_variation_sxx = 0.02 %}
{% set reliability_t_threshold = 2.0 %}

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
             then price_units_covar / price_variation_sxx
        end                                        as raw_slope,
        -- Residual sum of squares = syy - sxy^2/sxx, floored at 0 so a perfect
        -- fit reports a standard error of 0 instead of dividing by zero.
        case when price_variation_sxx > 0
             then greatest(units_variation_syy
                           - power(price_units_covar, 2) / price_variation_sxx, 0)
        end                                        as units_residual_ss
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
        c.df_units,
        round(c.raw_slope, 4)                      as price_elasticity_raw,
        case
            when c.raw_slope is not null and c.df_units > 0
             and c.units_residual_ss > 0
            then round(
                sqrt(c.units_residual_ss
                     / (c.df_units * c.price_variation_sxx)), 4
            )
        end                                       as price_elasticity_se,
        case
            when c.raw_slope is not null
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
    -- Nulled unless the panel could identify the slope at all.
    case when obs_days >= {{ min_obs_days }}
          and price_variation_sxx >= {{ min_price_variation_sxx }}
         then price_elasticity_raw
    end                                           as price_elasticity,
    price_elasticity_se,
    price_elasticity_t,
    price_variation_sxx,
    df_units,
    -- ... and flagged as trustworthy only when it is also distinguishable from
    -- zero at the stated t threshold.
    case when obs_days >= {{ min_obs_days }}
          and price_variation_sxx >= {{ min_price_variation_sxx }}
          and price_elasticity_t is not null
          and abs(price_elasticity_t) >= {{ reliability_t_threshold }}
         then true
         else false
    end                                           as is_reliable
from final
order by product_id, sale_month
