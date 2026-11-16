-- Intermediate POS sales enrichment: one row per transaction_item, joined to product,
-- location, loyalty member, and transaction-level promotion flags/savings.
-- This is the single source for downstream POS marts (mart_category_sales_performance, etc.)
--
-- PROMOTION ATTRIBUTION IS PER LINE SINCE verisim d7f9942 (t_dc3748b7).
-- transaction_items.discount is the dollar amount taken off that LINE, and every
-- coupon/deal dollar now sits on the line that carries the tag, so
-- allocated_promo_savings is the line's own money — not a pro-rata share of the
-- transaction's coupon_savings + deal_savings. The pro-rata allocation that used
-- to live here is gone on purpose: the header figure it distributed was the
-- source's own approximation of money the lines now report exactly, and
-- re-deriving a share of it would double-count on a line that already carries it.
-- (The column keeps its name for consumers; it is no longer an allocation.)
-- Two edges worth knowing, both deliberate:
--   * a line tagged by BOTH a coupon and a deal carries their SUM in one
--     discount, so this model cannot split it between coupon and deal;
--   * a scenario-activated department promotion (manual control.active_scenarios,
--     never part of a normal backfill) writes line discount with no coupon/deal
--     tag and with no header column of its own, so those lines report 0 here.
-- Rows written by the pre-fix generator (transaction_dt < 2026-11-16, the date the
-- source rolled d7f9942 to the slots) carry a coupon_id/deal_id with
-- discount = 0; they report 0, which is what their line actually holds. The
-- source does not rewrite history, so that era is a level change, not a gap.
-- mart_promotion_redemption does the per-promotion join (t_f0bdffaf).

{{
    config(
        materialized='table'
    )
}}

with items as (
    select * from {{ ref('stg_pos_transaction_items') }}
),

txns as (
    select
        transaction_id,
        location_id,
        transaction_date,
        member_id,
        coupon_savings,
        deal_savings,
        has_loyalty_member,
        has_coupon,
        has_deal
    from {{ ref('stg_pos_transactions') }}
),

products as (
    select
        product_id,
        product_name,
        category,
        subcategory,
        department_id,
        unit_cost,
        unit_margin,
        margin_pct
    from {{ ref('stg_pos_products') }}
),

locations as (
    select
        location_id,
        location_name,
        city,
        state,
        location_type
    from {{ ref('stg_locations') }}
),

members as (
    select
        member_id,
        tier as member_tier,
        points_balance as member_points_balance,
        signup_date as member_signup_date
    from {{ ref('stg_pos_loyalty_members') }}
),

joined as (
    select
        i.item_id,
        i.transaction_id,
        t.transaction_date,
        t.location_id,
        l.location_name,
        l.city,
        l.state,
        l.location_type,
        i.product_id,
        p.product_name,
        p.category,
        p.subcategory,
        p.department_id,
        t.member_id,
        m.member_tier,
        m.member_points_balance,
        t.has_loyalty_member,
        t.has_coupon,
        t.has_deal,
        t.coupon_savings,
        t.deal_savings,
        i.quantity,
        i.unit_price,
        i.discount,
        i.line_total,
        (i.line_total - coalesce(p.unit_cost, 0) * i.quantity) as line_margin_proxy,
        case
            when i.coupon_id is not null or i.deal_id is not null
                then coalesce(i.discount, 0)
            else 0
        end as allocated_promo_savings
    from items i
    join txns t          on t.transaction_id = i.transaction_id
    left join products p on p.product_id = i.product_id
    left join locations l on l.location_id = t.location_id
    left join members m   on m.member_id = t.member_id
)

select * from joined
