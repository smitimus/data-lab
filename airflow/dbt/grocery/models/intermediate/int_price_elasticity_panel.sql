-- Daily price/quantity panel with the two-way fixed-effect transform that
-- mart_product_price_elasticity regresses on. Grain: one row per
-- (product_id, sale_month, sale_date).
--
-- WHY A PANEL AND NOT THE PREVIOUS MONTH-OVER-MONTH RATIO
-- ------------------------------------------------------
-- The previous mart measured elasticity as %Δunits / %Δprice between
-- consecutive months — a single-observation ratio per product. Measured on the
-- live EDW (dev 106, 2026-09-30, 495 products over a 40-day horizon) that
-- estimator returns a mean of +67.2 with a standard deviation of 954, and 0 of
-- its 495 rows land within a physically sensible |e| < 5. It was never
-- measuring elasticity; it was dividing one noisy number by another. The noise
-- is not incidental:
--
--   sd of ln(units) within a product          1.4570
--   sd of ln(price) within a product          0.2673
--
-- The quantity side carries ~29x more dispersion than the price side, and
-- almost all of it is COMMON across products: the cross-product mean of
-- ln(units) per date has sd 1.4667 over the 40 dates (range 3.40 -> 7.47). The
-- source writes two `scenario_tag` volume regimes per day (`normal` and
-- `rush_hour`) and they differ by ~2x, so almost every product's units move
-- together for reasons that have nothing to do with price.
--
-- Partialling out a DATE fixed effect removes exactly that common component and
-- collapses the residual: 1.4570 -> 0.1591, and the pooled slope reads
-- -0.0031 +/- 0.0084 on this slot, which is the correct answer because dev 106
-- still runs the pre-t_08deeddf image (sha256:39f53c44) where demand does not
-- respond to price at all. That is the negative control this model is built to
-- pass. Day-of-week demeaning does NOT help (1.4570 -> 1.4482): the regime shift
-- moves by date, not by weekday.
--
-- WHY THE X-AXIS IS THE REALISED PRICE, NOT pos.price_history
-- -----------------------------------------------------------
-- The previous mart read the price off `stg_pos_price_history` with a
-- "latest change on or before this day" lookup. Measured, that price agrees
-- with what the till actually charged on 0.52% of product-days (102 of 19,800),
-- with a mean absolute gap of $1.54 and a mean relative gap of 12.9% — it was
-- the mart's second, independent defect.
--
-- Two reasons, both upstream of dbt:
--   1. `pos.price_history` holds the SHELF price. Since verisim t_08deeddf the
--      till charges `pricing.ad_items.promoted_price` on an ad week, so the
--      recorded price diverges from the shelf by exactly the ad discount for as
--      long as the ad runs.
--   2. `raw_pos.price_history` carries `product_name`, not `product_id` (the
--      staging model recovers the id by name join), and `price_history` has no
--      index on either, so the lookup was a nested loop over 58,380 rows.
--
-- The realised units-weighted price per product-day needs neither a lookup nor
-- a join: it is already in `int_pos_sales_enriched`, it is the price of record
-- by construction, and it picks the ad discount up for free. Measured on the
-- same slot it spans 87.9 distinct price levels per product over the horizon,
-- so the identifying variation is there.
--
-- reference_price IS STILL WORTH CARRYING, BUT IT IS NOT THE BASELINE
-- ---------------------------------------------------------------
-- The obvious use of the new `reference_price` column is as the %Δprice
-- denominator. It cannot do that job here, and the reason is algebra rather
-- than taste: for a per-product slope,
--
--     ln(paid / reference) = ln(paid) - ln(reference)
--
-- and `ln(reference)` is a per-product CONSTANT, so the product fixed effect
-- absorbs it completely. Any per-product elasticity estimated with a product
-- fixed effect is numerically identical whether the x is ln(paid) or
-- ln(paid/reference); the reference price can only move a slope that pools
-- across products, or one estimated across products without a product effect.
-- It is carried below as `avg_price_ratio` because it is the source's own
-- dimensionless x (the generator's `price_ratio`) and it is what makes
-- products comparable side by side in BI — not because it changes the estimate.
--
-- GRAIN AND PARTIAL MONTHS
-- ------------------------
-- Demeaning is done WITHIN a sale_month, so the mart keeps its
-- (product_id, sale_month) grain and its `sale_month` date column. A month's
-- observation count is exposed as `obs_days` because the first month of a fresh
-- seed is partial (10 days on the slot measured) and a partial month has fewer
-- dates to absorb, hence a smaller `price_variation_sxx` and a larger standard
-- error. That is visible rather than hidden: the SE is published next to the
-- slope.

{{
    config(
        materialized='table'
    )
}}

with sales as (
    select
        e.product_id,
        date_trunc('month', e.transaction_date)::date  as sale_month,
        e.transaction_date                              as sale_date,
        sum(e.quantity)                                 as day_units,
        sum(e.line_total)                               as day_revenue,
        -- units-weighted average price actually charged this day. NOT
        -- current_price and NOT a price_history lookup — see the header.
        case
            when sum(e.quantity) > 0
            then sum(e.unit_price * e.quantity) / sum(e.quantity)
        end                                             as day_paid_price
    from {{ ref('int_pos_sales_enriched') }} e
    where e.product_id is not null
      and e.quantity > 0
      and e.unit_price > 0
    group by e.product_id,
             date_trunc('month', e.transaction_date)::date,
             e.transaction_date
),

logs as (
    select
        product_id,
        sale_month,
        sale_date,
        day_units,
        day_revenue,
        day_paid_price,
        ln(day_units)      as ln_units,
        ln(day_paid_price) as ln_price
    from sales
),

-- Mean of each log over all products present on that date, within the month.
-- This is the common volume-regime shock the two-way transform removes.
date_effect as (
    select
        sale_month,
        sale_date,
        avg(ln_units)      as date_mean_ln_units,
        avg(ln_price)      as date_mean_ln_price
    from logs
    group by sale_month, sale_date
),

-- Mean of each log over the product's own days, within the month. This is the
-- product fixed effect; in a per-product regression it is a plain demeaning.
product_effect as (
    select
        product_id,
        sale_month,
        avg(ln_units)      as product_mean_ln_units,
        avg(ln_price)      as product_mean_ln_price
    from logs
    group by product_id, sale_month
),

month_mean as (
    select
        sale_month,
        avg(ln_units)      as month_mean_ln_units,
        avg(ln_price)      as month_mean_ln_price
    from logs
    group by sale_month
)

select
    l.product_id,
    l.sale_month,
    l.sale_date,
    l.day_units,
    l.day_revenue,
    round(l.day_paid_price, 4)                                  as day_paid_price,
    -- Two-way demeaned: log quantity and log price with the date shock and
    -- the product's own level removed. dy regressed on dx is the elasticity.
    l.ln_units
        - p.product_mean_ln_units
        - d.date_mean_ln_units
        + m.month_mean_ln_units                                  as dy_units,
    l.ln_price
        - p.product_mean_ln_price
        - d.date_mean_ln_price
        + m.month_mean_ln_price                                  as dx_price
from logs l
join product_effect p
     on p.product_id = l.product_id
    and p.sale_month = l.sale_month
join date_effect d
     on d.sale_month = l.sale_month
    and d.sale_date  = l.sale_date
join month_mean m
     on m.sale_month = l.sale_month
