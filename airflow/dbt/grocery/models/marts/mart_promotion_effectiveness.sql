-- Weekly ad promotion effectiveness: ad items vs. non-ad transaction volumes,
-- with promo lift vs baseline.
-- Grain: one row per (ad_week_start, ad_week_end, ad_name, product_id, is_ad_item,
--         discount_pct, promoted_price).
-- Source: stg_pricing_weekly_ads, stg_pricing_ad_items, stg_pos_transaction_items,
--         stg_pos_transactions, stg_pos_products (data-lab#26).
--
-- WHAT CHANGED (data-lab t_75b61c1a, source-side verisim t_08deeddf)
-- ---------------------------------------------------------------
-- The card asked for `promo_lift_vs_baseline_pct` to be re-baselined now that the
-- ad price reaches `unit_price`. Measuring it first showed the old number was
-- wrong for a different and larger reason. On the live EDW (dev 106, 495
-- products, 40-day horizon):
--
--   1. IT WAS ~700x TOO BIG, AND NOT BECAUSE OF THE AD.
--      The old figure averaged +125.58 over its 149 ad rows. The source writes
--      two `scenario_tag` volume regimes per day (`normal` and `rush_hour`,
--      ~2x apart), so a product's units track which DAYS its ad week happens to
--      contain, not whether it was discounted. Holding the date effect constant
--      the same ad days measure +0.18%, not +125.58% — the old comparison was
--      reading the calendar.
--
--      `promo_lift_vs_baseline_pct` is now the coefficient on an `is_ad_item`
--      dummy in a log-units model with product and date fixed effects, i.e.
--      exp(beta) - 1. Demeaning rather than regressing explicitly keeps this in
--      plain SQL, and because both effects are removed the dummy's
--      cross-products with them vanish, so the slope of the residual on the
--      dummy IS the coefficient the full fixed-effects model would give.
--
--      The OLD number is kept alongside as `promo_lift_naive_pct` so the change
--      is auditable and a dashboard can show both. It is not asserted anywhere;
--      it is the previous definition, verbatim.
--
--   2. THE BASELINE AVERAGED OVER COMBINATIONS, NOT WEEKS.
--      `group by` included `discount_pct` and `promoted_price`, so a product
--      with several off-ad weeks produced one row per (week, discount, price)
--      tuple — measured 6.70 off-ad rows per product against 7 ad weeks — and
--      "the average off-ad units" averaged over those tuples. The baseline is
--      now computed at the grain it claims: one number per product, over its
--      off-ad DAYS.
--
--   3. THE AD PRICE NOW REACHES unit_price (t_08deeddf).
--      Before, an ad item was charged the shelf price and merely tagged, so the
--      discount existed in `pricing.ad_items` and nowhere else. Now
--      `transaction_items.unit_price` is the promoted price on an ad week, so
--      `avg_unit_price` genuinely differs between ad and non-ad rows for the
--      first time, and the discount reaches demand through the same elasticity
--      channel as any other price move.
--
--      `avg_shelf_vs_charged` is the gap between the reference price and what
--      the till charged. On a REDEPLOYED slot that gap IS the ad discount, which
--      is what the name says it is. On a slot still running a pre-t_08deeddf
--      image it is NOT: `stg_pos_products.reference_price` falls back to
--      `current_price`, so the column reports how far a product's live price
--      has drifted from the price its historic lines were written at — measured
--      on dev 106 as a mean of +$15.36 with a range of -$10.22 to +$90.69,
--      i.e. product price variation, not promotion. The authoritative discount
--      on any slot is `discount_pct` and `promoted_price`, which come straight
--      from `pricing.ad_items`.
--
-- NO HARD-CODED EXPECTED VALUE
-- --------------------------
-- There is deliberately no value band on `promo_lift_vs_baseline_pct`. It is a
-- measured quantity whose true value depends on the source's own draw, so a
-- band would assert the answer instead of measuring it. What is asserted is
-- what must hold structurally: the lift is NULL (not 0) when a product has too
-- few off-ad days to compare against, and `is_reliable` is false until the
-- coefficient clears a stated t threshold.
--
-- WHAT `is_reliable` IS, AND WHAT IT IS NOT (t_af72c6c5)
-- -----------------------------------------------------
-- It is the per-row predicate `abs(promo_lift_t) >= promotion_reliability_t`
-- (dbt_project.yml, 2.0) AND the product having at least `min_off_ad_days` off-ad
-- days. It is NOT a family-wise or false-discovery-controlled statement, and the
-- column name overstates it.
--
-- THE SUBTLETY THIS MART HAS AND THE ELASTICITY MART DOES NOT: `promo_lift_t` is
-- a PER-PRODUCT coefficient (one per product, from that product's own daily
-- panel), carried unchanged onto each of the product's four ad-week rows. So the
-- predicate is applied per ROW but the tests are per PRODUCT — measured
-- 2026-11-29, both slots:
--
--   slot      mart rows  products  rows with a t  products with a t
--   dev/106     1980        495         288               72
--   test/107    1980        495         316               79
--
--   slot      flagged rows  flagged products  expected by chance  max |t|
--   dev/106        28              7           3.6 products (14.4 rows)  3.4807
--   test/107       16              4           3.95 products (15.8 rows) 2.8521
--
-- Every product's t appears on exactly 4 rows (rows_per_product = 4, 0 products
-- mixing flagged and unflagged rows), so counting rows multiplies one test by
-- four. Read against the INDEPENDENT count, about half of dev's 7 flagged
-- products and all four of test's are what a 5% per-test null predicts: at these
-- dfs (17..25) the two-sided tail at |t| = 2 is 0.0565..0.0617, so ~4.1 / ~4.6
-- products are expected, against 7 and 4 observed.
--
-- CORRECTING FOR MULTIPLICITY WAS MEASURED AND REJECTED. With m = the 72 / 79
-- products carrying a t, the Bonferroni cut is |t| >= 3.868 (df 25) .. 4.043
-- (df 19) on dev and 3.904 (df 25) .. 4.177 (df 17) on test; the largest |t| on
-- either slot is 3.4807, so 0 of the 7 / 4 flagged products survive. Benjamini-
-- Hochberg at q = 0.05 finds 0 discoveries as well (smallest p 0.00185 dev /
-- 0.00859 test, against a rank-1 cut of 0.000694 / 0.000633). A corrected
-- threshold would not make this column precise, it would make it constant false,
-- and it would be a property of the build's product set rather than of the row:
-- a product could lose its flag because an unrelated SKU entered the run. So the
-- cut stays at 2 and the RATE is what gets published, here and in marts.yml.
-- A consumer that needs error control should compute a p-value and apply its own
-- multiplicity rule. The mart publishes `off_ad_days` and `on_ad_days`, and the
-- residual df is `greatest(off_ad_days + on_ad_days - 3, 1)` — the two effects
-- and the dummy taken out of the day count (that is the `df_units` the
-- elasticity mart publishes as a column; here it is derived from two, so the
-- p-value is formable on a row with a t).
-- Note the cut is df-blind in the same way: 1 of dev's 7 flagged products
-- (t = 2.0545, df 21) sits BELOW its own 5% critical value of 2.080.
--
-- The `ad_pricing_era` caveat above is a SEPARATE fact and is deliberately not
-- folded into this flag: "the estimate is about two standard errors from zero"
-- and "the advertised price reached the till" are different questions, one about
-- this row's arithmetic and one about the source's history.

{{
    config(
        materialized='table'
    )
}}

-- Minimum off-ad days a product needs before its ad weeks can be compared to
-- anything. Below this the lift is not published rather than published as 0.
{% set min_off_ad_days = 3 %}
{# -- The |t| cut is a VAR, not a local set: the singular test
   -- `assert_promo_lift_is_measurable` asserts `is_reliable` tracks this same
   -- number, and hardcoding 2.0 in both files was two places to drift from one
   -- another (t_af72c6c5). See dbt_project.yml for why it stays 2.0 and what is
   -- published about its false-discovery rate instead. #}
{% set reliability_t_threshold = var('promotion_reliability_t', 2.0) %}

{# -- The date verisim's `price_of_record` shipped (62d16c6 / t_08deeddf,
   -- 2026-09-30 23:16Z). Before it, the generator priced every line at the live
   -- shelf price, so an advertised price existed in `pricing.ad_items` and
   -- nowhere else. Everything the mart measures about AD RESPONSE — the lift, its
   -- t statistic, `is_reliable` — is computed from units, and units do respond to
   -- `unit_price`, so on a pre-deploy window the mart is measuring a price move
   -- the till never made.
   --
   -- It is a VAR rather than a literal so the model and
   -- tests/assert_ad_windows_predate_ad_pricing_are_not_read_as_a_discount.sql
   -- read the SAME boundary. A boundary copied into two files is a boundary that
   -- will be edited in one of them. #}
{% set ad_pricing_live_from = var('ad_pricing_live_from', '2026-09-30') %}

with ads as (
    select * from {{ ref('stg_pricing_weekly_ads') }}
),

products as (
    select
        product_id,
        product_name,
        sku,
        category,
        reference_price
    from {{ ref('stg_pos_products') }}
),

-- ---------------------------------------------------------------------------
-- ONLY ADS THAT PUBLISH A DISCOUNT OFF THE SKU'S REFERENCE PRICE (t_8686afda)
-- ---------------------------------------------------------------------------
-- Since verisim c0e1da4 an ad item's price is
--     promoted_price = reference_price * (1 - discount_pct)
-- and that identity is what `ad_item_reference_basis` tests. Rows materialised by
-- the PRE-fix code carry `current_price * (1 - discount_pct)` instead, against a
-- shelf price that ran away from its pivot (7.38x median / 61.4x max on test/107)
-- — measured on test/107, `promoted_price / reference_price` reaches 5.70 on the
-- 2026-11-09 window and 36.08 on 2026-11-16, against a 0.60-0.90 band everywhere
-- the shelf price still sat near its pivot. Those rows advertise a price no till
-- charged and are EXCLUDED, not recomputed: recomputing would invent a price the
-- source never published. Their sale lines fall back to off-ad rows, which is
-- what they were at the till (the discount never reached it).
--
-- This is deliberately an identity test rather than a `created_at >= deploy`
-- cut-over: a reseed re-materialises the whole ad history at a new clock, so on a
-- reseeded slot every row is newer than any deploy instant — a date boundary
-- would exclude the very rows the fix repaired. See the macro.
ad_items as (
    select
        ai.ad_item_id,
        ai.ad_id,
        ai.product_id,
        ai.promoted_price,
        ai.discount_pct
    from {{ ref('stg_pricing_ad_items') }} ai
    join products p on p.product_id = ai.product_id
    where {{ ad_item_reference_basis('ai', 'p') }}
),

txn_items as (
    select * from {{ ref('stg_pos_transaction_items') }}
),

transactions as (
    select
        transaction_id,
        transaction_date    as sale_date
    from {{ ref('stg_pos_transactions') }}
),

labeled as (
    select
        t.sale_date,
        a.ad_id,
        a.ad_name,
        a.start_date                                    as ad_week_start,
        a.end_date                                      as ad_week_end,
        ti.product_id,
        p.product_name,
        p.category,
        ai.discount_pct,
        ai.promoted_price,
        p.reference_price,
        -- The advertised discount on the source's OWN basis, as a ratio. On a
        -- post-c0e1da4 row this is exactly `1 - discount_pct / 100` by
        -- construction (that identity is what the ad_items filter tests), and
        -- that is the point: comparisons against a live/current shelf price now
        -- read the mean-reverting walk's +-5% noise rather than a real
        -- difference, so the promoted-vs-shelf comparison is anchored here.
        case
            when p.reference_price > 0
             and nullif(ai.promoted_price, '') is not null
            then round(nullif(ai.promoted_price, '')::numeric / p.reference_price, 4)
        end                                             as promoted_price_ratio,
        ti.quantity,
        ti.unit_price,
        ti.line_total,
        case when ai.ad_item_id is not null then true else false end as is_ad_item
    from txn_items ti
    join transactions t on t.transaction_id = ti.transaction_id
    left join ads a
        on t.sale_date between a.start_date and a.end_date
    left join ad_items ai
        on ai.product_id = ti.product_id
       and ai.ad_id      = a.ad_id
    left join products p on p.product_id = ti.product_id
),

weekly_summary as (
    select
        ad_week_start,
        ad_week_end,
        ad_name,
        product_id,
        product_name,
        category,
        is_ad_item,
        discount_pct,
        promoted_price,
        count(distinct sale_date)               as days_active,
        sum(quantity)                           as total_units_sold,
        sum(line_total)::numeric(14,2)          as total_revenue,
        -- What the till charged. Since t_08deeddf this is the PROMOTED price on
        -- an ad week, so it is the price of record rather than the shelf price.
        avg(unit_price)::numeric(10,2)          as avg_unit_price,
        -- The everyday price, so the discount the ad actually applied is the gap
        -- between the two instead of something inferred from discount_pct.
        -- Aggregated from `labeled.reference_price` (carried through the join)
        -- rather than from the products CTE, which the GROUP BY folds away.
        avg(reference_price)::numeric(10,2)        as avg_shelf_price,
        -- Constant within the group: one ad item per (ad, product). Carried with
        -- max() because it is a per-group attribute, not an average.
        max(promoted_price_ratio)                  as promoted_price_ratio
    from labeled
    where ad_week_start is not null
    group by
        ad_week_start, ad_week_end, ad_name, product_id, product_name,
        category, is_ad_item, discount_pct, promoted_price
),

-- ---------------------------------------------------------------------
-- The lift, measured as a coefficient rather than as a raw ratio.
-- ---------------------------------------------------------------------
daily as (
    select
        l.product_id,
        l.sale_date,
        bool_or(l.is_ad_item)               as is_ad_item,
        sum(l.quantity)                     as day_units
    from labeled l
    where l.ad_week_start is not null
      and l.quantity > 0
    group by l.product_id, l.sale_date
),

daily_logs as (
    select
        product_id,
        sale_date,
        case when is_ad_item then 1 else 0 end as ad_flag,
        ln(day_units)                        as ln_units
    from daily
    where day_units > 0
),

product_effect as (
    select product_id, avg(ln_units) as product_mean_ln_units
    from daily_logs
    group by product_id
),

date_effect as (
    select sale_date, avg(ln_units) as date_mean_ln_units
    from daily_logs
    group by sale_date
),

grand_mean as (
    select avg(ln_units) as grand_mean_ln_units
    from daily_logs
),

residual as (
    select
        d.product_id,
        d.sale_date,
        d.ad_flag,
        d.ln_units
            - p.product_mean_ln_units
            - t.date_mean_ln_units
            + g.grand_mean_ln_units        as dy_units
    from daily_logs d
    join product_effect p on p.product_id = d.product_id
    join date_effect t     on t.sale_date   = d.sale_date
    cross join grand_mean g
),

lift_coefficients as (
    select
        product_id,
        sum(ad_flag * dy_units)             as ad_units_covar,
        sum(ad_flag::numeric * ad_flag)     as ad_flag_sxx,
        sum(dy_units * dy_units)            as units_variation_syy,
        count(*) filter (where ad_flag = 0) as off_ad_days,
        count(*) filter (where ad_flag = 1) as on_ad_days
    from residual
    group by product_id
),

lift as (
    select
        product_id,
        off_ad_days,
        on_ad_days,
        ad_flag_sxx,
        -- exp(beta) - 1, the multiplicative lift the ad is associated with.
        case when ad_flag_sxx > 0
             then exp(ad_units_covar / ad_flag_sxx) - 1
        end                                  as raw_lift_pct,
        -- Residual spread of the log-units model for this product, reused to put
        -- a standard error on the lift.
        --
        -- `ad_flag_sxx` is the count of ON-AD days, so it is 0 for every product
        -- that never appeared in an ad. The guard is on `ad_flag_sxx > 0`, not
        -- merely on the expression, because `power(sxy, 2) / ad_flag_sxx` is
        -- evaluated as a division: with sxx = 0 PostgreSQL raises
        -- `division by zero` and the whole model fails, rather than returning a
        -- NULL for that product. Caught by assert_promo_lift_is_measurable on
        -- dev 106 before the guard was here.
        case when ad_flag_sxx > 0
             then greatest(units_variation_syy
                           - power(ad_units_covar, 2) / ad_flag_sxx, 0)
        end                                  as units_residual_ss,
        -- Days, less the two effects partialled out, less the dummy.
        greatest(off_ad_days + on_ad_days - 3, 1) as df_units
    from lift_coefficients
),

lift_stats as (
    -- Everything the final select needs about the lift, in one place, so no
    -- column has to be re-derived from another.
    select
        product_id,
        off_ad_days,
        on_ad_days,
        ad_flag_sxx,
        units_residual_ss,
        df_units,
        -- exp(beta) - 1: the multiplicative lift associated with the ad.
        raw_lift_pct,
        -- The standard error of the LOG-scale coefficient beta, i.e. of
        -- ln(1 + lift). It is a magnitude, so it is ABSOLUTE: an earlier
        -- version multiplied by `ln(1 + raw_lift_pct)`, which carries the sign
        -- of the estimate, and therefore published a negative standard error
        -- for every product whose measured lift was negative (441 rows on dev
        -- 106). Caught by assert_promo_lift_is_measurable.
        case
            when units_residual_ss > 0 and df_units > 0 and ad_flag_sxx > 0
            then round(
                sqrt(units_residual_ss / (df_units * ad_flag_sxx)), 6
            )
        end                                  as lift_se_log,
        -- ... and the sign test lives on the coefficient itself.
        case
            when raw_lift_pct is not null and raw_lift_pct > -1
             and units_residual_ss > 0 and df_units > 0 and ad_flag_sxx > 0
            then round(
                ln(1 + raw_lift_pct)
                / sqrt(units_residual_ss / (df_units * ad_flag_sxx)), 4
            )
        end                                  as promo_lift_t
    from lift
),

-- Baseline at the grain it claims: ONE number per product, the mean units on
-- its off-ad days. Not an average over off-ad (week, discount, price) tuples.
baseline as (
    select d.product_id, avg(d.day_units) as baseline_units_per_day
    from daily d
    where d.is_ad_item = false
    group by d.product_id
),

-- The previous definition, kept verbatim so the re-baseline is auditable.
naive_baseline as (
    select product_id, avg(nullif(total_units_sold, 0)) as baseline_weekly_units
    from weekly_summary
    where is_ad_item = false
    group by product_id
)

select
    w.ad_week_start,
    w.ad_week_end,
    -- ------------------------------------------------------------------
    -- DID THE ADVERTISED PRICE REACH THE TILL DURING THIS WINDOW?
    -- ------------------------------------------------------------------
    -- `is_reliable` answers "is the estimate big relative to its standard
    -- error" and NOTHING ELSE. It is not, and must not be made into, a claim
    -- that the advertised price was ever charged: it is computed from units and
    -- a t statistic, and on a window that closed before t_08deeddf the
    -- advertised price was never rung at all. A reader who filters
    -- `is_reliable = true` alone therefore gets pre-deploy windows presented as
    -- measured ad response. This column is what lets them tell.
    --
    -- The distinction is kept in TWO columns on purpose rather than folded into
    -- is_reliable. "The sample was big enough" and "the discount was applied"
    -- are different facts about a row, and the second one is a property of the
    -- source's HISTORY, not of this row's arithmetic. Overloading is_reliable
    -- would silently change what an already-published boolean means to every
    -- consumer and would break assert_promo_lift_is_measurable, which pins it to
    -- |t| >= 2.
    --
    -- THREE values, not a boolean, and the reason is measured: the deploy sits
    -- INSIDE an ad week. Ad weeks here are Mon..Sun and 2026-09-30 is a
    -- Wednesday, so window 2026-09-28..2026-10-04 contains it — 3 of its 7 days
    -- were priced by pre-deploy code and 4 by post-deploy code. A boolean
    -- `ad_week_end >= deploy` would call that week fully live while more than a
    -- third of it was not, which is the same mis-report this column exists to
    -- prevent. Measured CT107 2026-10-25, 8 ad weeks: 4 pre_deploy, 1
    -- straddles_deploy (24 ad rows, 7 of them is_reliable), 3 post_deploy.
    --
    -- STRICT on both comparisons, so a window is 'post_deploy' only when it
    -- starts AFTER the deploy date and 'pre_deploy' only when it ENDS BEFORE it.
    -- Anything touching the boundary is 'straddles_deploy'.
    case
        when w.ad_week_end   <  date '{{ ad_pricing_live_from }}' then 'pre_deploy'
        when w.ad_week_start >  date '{{ ad_pricing_live_from }}' then 'post_deploy'
        else 'straddles_deploy'
    end                                                     as ad_pricing_era,
    w.ad_name,
    w.product_id,
    w.product_name,
    w.category,
    w.is_ad_item,
    w.discount_pct,
    w.promoted_price,
    w.days_active,
    w.total_units_sold,
    w.total_revenue,
    w.avg_unit_price,
    w.avg_shelf_price,
    round(w.avg_shelf_price - w.avg_unit_price, 2)          as avg_shelf_vs_charged,
    -- The advertised discount, measured on the source's own basis. NULL on
    -- off-ad rows by construction. `promoted_vs_reference_pct` must agree with
    -- `discount_pct` on every published ad row; a divergence is asserted by
    -- tests/assert_promoted_price_is_a_reference_discount.sql rather than left
    -- for a reader to notice.
    w.promoted_price_ratio,
    round((1 - w.promoted_price_ratio) * 100, 2)            as promoted_vs_reference_pct,
    b.baseline_units_per_day,
    nb.baseline_weekly_units,
    l.off_ad_days,
    l.on_ad_days,
    -- Measured: the is_ad_item coefficient with product and date effects out.
    -- NULL, not 0, when the product has too few off-ad days to compare against;
    -- the old model reported a hard 0 there, which is indistinguishable from a
    -- real zero.
    case when l.off_ad_days >= {{ min_off_ad_days }}
         then round(l.raw_lift_pct * 100, 2)
    end                                                     as promo_lift_vs_baseline_pct,
    l.lift_se_log                                      as promo_lift_se,
    l.promo_lift_t,
    -- The pre-t_75b61c1a figure, unchanged, for comparison. Reported, never
    -- tested: it reads the date regime rather than the ad.
    case when nb.baseline_weekly_units > 0
         then round((w.total_units_sold - nb.baseline_weekly_units)
                    / nb.baseline_weekly_units * 100, 2)
    end                                                     as promo_lift_naive_pct,
    case when l.off_ad_days >= {{ min_off_ad_days }}
          and l.promo_lift_t is not null
          and abs(l.promo_lift_t) >= {{ reliability_t_threshold }}
         then true
         else false
    end                                                     as is_reliable
from weekly_summary w
left join baseline b       on b.product_id  = w.product_id
left join naive_baseline nb on nb.product_id = w.product_id
left join lift_stats l     on l.product_id  = w.product_id
order by ad_week_start desc, is_ad_item desc, total_units_sold desc
