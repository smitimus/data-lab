-- DISCOUNT IS LINE MONEY, NOT A PER-UNIT AMOUNT (t_dc3748b7, verisim d7f9942).
-- pos.transaction_items.discount is the DOLLAR amount discounted off that line,
-- so line_total = quantity * unit_price - discount. Until the source fix of
-- 2026-11-16 it was a per-unit amount and this model read it that way
-- (line_total = (unit_price - discount) * quantity), which multiplied the
-- discount by the quantity a second time on every multi-unit or weighed line
-- and silently understated net_revenue. History written by the old generator
-- keeps discount = 0, which is the degenerate but consistent case of the same
-- formula — do not "restore" the per-unit reading.
--
-- Coupon / combo-deal attribution (t_f0bdffaf). coupon_id / deal_id were
-- hardcoded NULL here until the promotion windows upstream agreed with the
-- usage (t_01b4fe4f): the ids were always present and FK-valid on the API
-- payload, but a date assert over them was red on source data, and surfacing
-- the ids turned a vacuous pass into a real one. This is a straight
-- pass-through — same column names and types as the source, so a value change,
-- not a schema change. Downstream, mart_promotion_redemption switches from its
-- type-level fallback rollup to per-promotion attribution; it is a table, so it
-- has to be re-run for the ids to reach it.
with source as (
    select * from {{ source('raw_pos', 'transaction_items') }}
),

products as (
    -- The CASCADE hazard on this reference, recorded because it cost real time
    -- to diagnose and it will recur the next time a staging view gains a column.
    --
    -- `stg_pos_products` is a staging VIEW, and dbt materialises a view whose
    -- column list changes as `drop view if exists ... cascade` + `create view`
    -- — it cannot `CREATE OR REPLACE` when the shape differs, which dbt proved
    -- by erroring `cannot drop columns from view` / `cannot change name of view
    -- column`. That CASCADE destroys every dependent of the dropped view,
    -- INCLUDING this one, and leaves no trace: the model file is present, its
    -- SQL is valid, `raw_pos.transaction_items` holds 5,406,503 rows, and
    -- `to_regclass` alone returns ABSENT.
    --
    -- Measured on dev 106, 2026-10-01:
    --     dbt run --select stg_pos_products          -> items view ABSENT
    --     (repeating it with an UNCHANGED column set -> items view ABSENT again)
    --
    -- So it is not a one-off and it is not specific to the two columns this
    -- card adds; any single-model `dbt run --select <model>` on an upstream
    -- staging view takes this view down with it. `grocery_dbt` is immune because
    -- STAGING_MODELS is ordered — `stg_pos_products` is entry 6 and this model
    -- is entry 9 — so the DAG always rebuilds this view after the cascade. Only
    -- an out-of-DAG single-model run (which is how a dbt task is invoked, so
    -- also how a human verifies one) hits it.
    select
        product_id,
        department_id
    from {{ ref('stg_pos_products') }}
),

renamed as (
    select
        s.item_id,
        s.transaction_id,
        s.product_id,
        p.department_id,
        s.product_name,
        s.category,
        s.location_id,
        s.quantity::numeric                             as quantity,
        s.unit_price::numeric                           as unit_price,
        s.discount::numeric                             as discount,
        s.quantity::numeric * s.unit_price::numeric
            - coalesce(s.discount::numeric, 0)             as line_total,
        s.transaction_dt::timestamptz                   as transaction_dt,
        s.coupon_id::text                               as coupon_id,
        s.deal_id::text                                 as deal_id
    from source s
    left join products p on p.product_id = s.product_id
)

select * from renamed
