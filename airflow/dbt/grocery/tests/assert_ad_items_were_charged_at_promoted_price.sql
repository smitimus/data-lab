{{ config(severity='error', tags=['post_marts']) }}

-- assert_ad_items_were_charged_at_promoted_price
--
-- WHY THIS EXISTS
-- `mart_promotion_effectiveness` groups on `discount_pct` and publishes
-- `avg_shelf_vs_charged` as "the ad discount", so the mart has always assumed the
-- price an ad PUBLISHES is the price the till CHARGES. Nothing asserted it, and
-- nothing could: `stg_pricing_ad_items.promoted_price` is TEXT (it passes the
-- source through unchanged and `raw_pricing.*` is all text), so the card's
-- proposed `abs(ti.unit_price - ai.promoted_price)` is
-- `operator does not exist: text - numeric` on every slot and would have failed
-- to COMPILE. The same typing is why `mart_promotion_effectiveness` carries
-- `discount_pct` as text and cannot `avg()` it. The casts live here; the typing
-- question belongs to the staging model.
--
-- WHAT IT ASSERTED TO CATCH, AND DID
-- On a source where the ad price never reaches the till, measured on CT106's
-- verisim source DB (1.2M transactions / 7,072,041 transaction_items,
-- 2026-08-22..2026-10-04): 149 ad item-weeks, 130 of them with NOT ONE line
-- rung at the advertised price, and `transaction_items.discount` 0.0 on all
-- 7,072,041 lines. `pricing.ad_items.promoted_price` is frozen at ad-creation
-- time (verisim `promotions.py:83`) against a shelf price the price walk then
-- moves away from. The mart was grouping on a discount depth while pricing off a
-- stale snapshot. That source defect is verisim's (t_f963eeb1); this is the
-- guard on our side of the line.
--
-- WHY `at_promo = 0` AND NOT A RATE
-- A threshold invites a constant to go stale the way the row-count ceilings it
-- replaces did (t_05fa0b73, t_a1870757). The measured separation here does not
-- need one, because it is not a distribution — it is a total:
--
--     CT107 (redeployed) : 100 of 100 item-weeks have >= 1 line at the
--                          advertised price; 0 fail. Coverage WITHIN the passing
--                          item-weeks runs 70.9%-100.0% (mean 89.7%), because
--                          the till legitimately rings some lines off-plan.
--     CT106 (pre-fix)    : 130 of 149 item-weeks have ZERO.
--
-- So "no line at all" separates the two slots with a margin of 0 vs 130, and any
-- rate threshold I could pick would be arbitrary against that: 90% fails 46 of
-- of a healthy 100, and 1% is a rule dressed up as a number. Asking only that the
-- advertised price be rung AT ALL keeps the signal that is actually categorical
-- (the discount reached the till or it did not) and discards the incidental
-- overlap that is not a defect. The per-item-week coverage numbers are reported
-- in the failure detail so a reader can see the shape without the test having to
-- adjudicate it.
--
-- WHY THE GRAIN IS THE AD ITEM-WEEK
-- A discount that was never applied applies to every line in the window, so the
-- failure unit is the product-in-an-ad, not the line. A per-line assertion would
-- return tens of thousands of rows to describe one broken ad.
--
-- LINES ARE ATTRIBUTED BY (product_id, ad window), NOT BY AN AD MARKER
-- `transaction_items` carries no ad id, so attribution is positional. The
-- off-promo lines this test tolerates are priced at 1.07x-1.61x the advertised
-- price (measured), which is coupon / combo-deal / clearance overlap on the same
-- SKU, not a missed discount. That is why the guard asks "was the ad price rung
-- at all" and not "was every line rung at the ad price".
--
-- ZERO ROWS WHEN THERE IS NO AD DATA: a slot whose `pricing.ad_items` is empty
-- has no ad to be unpriced, and that is not a failure. The inner joins make the
-- test vacuous rather than failing.
--
-- MEASURED HEALTHY-STATE DETAIL, for whoever reads a red run next
-- Coverage by day-offset into the window on CT107 is 28.2% on day 0 and 100.0%
-- on days 1, 2, 3 and 5, with 73.0% on day 4. The ad price therefore does not
-- reach the till on the first day of a flight, and there is a second partial day
-- in each window. That is a source behaviour worth a verisim ticket in its own
-- right — it means day 0 of every ad sells at roughly 72% margin to the shelf —
-- but it is NOT this test's business, and demoting this guard to `warn` over it
-- would cost the one assertion that catches a discount that never prices at all.
-- Filed to verisim-dev as the day-0 ad pricing gap (t_45b396ae).
--
-- `post_marts` tag: refs mart models, so this must run AFTER run_marts
-- (dbt_test_staging excludes the tag). Same contract as the sibling asserts.
--
-- Returns rows on failure (dbt fails if any rows are returned).

with ad_item_weeks as (
    -- One row per (ad, product) pair with the ad's flight window.
    select
        ai.ad_id,
        ai.product_id,
        ai.promoted_price::numeric  as promoted_price,
        ai.discount_pct::numeric    as discount_pct,
        wa.start_date,
        wa.end_date
    from {{ ref('stg_pricing_ad_items') }} ai
    join {{ ref('stg_pricing_weekly_ads') }} wa on wa.ad_id = ai.ad_id
),

charged as (
    -- Lines rung for that product inside that ad's flight window, and how many
    -- of them were rung at the advertised price.
    select
        w.ad_id,
        w.product_id,
        w.promoted_price,
        w.discount_pct,
        count(*)                                                     as lines,
        count(*) filter (
            where abs(ti.unit_price - w.promoted_price) < 0.01
        )                                                            as at_promo
    from ad_item_weeks w
    join {{ ref('stg_pos_transactions') }} t
      on t.transaction_date between w.start_date and w.end_date
    join {{ ref('stg_pos_transaction_items') }} ti
      on ti.transaction_id = t.transaction_id
     and ti.product_id     = w.product_id
    group by 1, 2, 3, 4
)

select
    c.ad_id,
    c.product_id,
    c.promoted_price,
    c.discount_pct,
    c.lines,
    c.at_promo,
    'ad item-week was never rung at its advertised promoted_price' as failure
from charged c
where c.at_promo = 0