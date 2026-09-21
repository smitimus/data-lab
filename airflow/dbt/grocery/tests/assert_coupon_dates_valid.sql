{{ config(enabled=false) }}

-- Coupons applied to transaction items must have been valid at the time of the
-- transaction. Catches coupons used before valid_from or after valid_until.
-- Returns rows on failure (dbt fails if any rows returned).
--
-- DISABLED (t_77692c68). Until t_7c8a145 this file was `select 1 where false`,
-- i.e. a no-op: it could not fail, and because it lives in tests/ (no path
-- selector reaches it) it was in no DAG selection either, so it never even ran.
-- It now carries the real assertion but stays disabled because it cannot pass
-- yet. Re-enable (t_f0bdffaf) only when BOTH hold:
--   1. stg_pos_transaction_items.coupon_id is populated — it is currently
--      hardcoded to `null::text` in models/staging/stg_pos_transaction_items.sql
--      even though raw_pos.transaction_items.coupon_id has 34,997 non-null,
--      FK-valid values. With the column null the assertion below passes
--      vacuously, which is worse than being disabled.
--   2. raw_pos.coupons.valid_from/valid_until describe the window the coupon was
--      actually usable in. Today all 8 coupon rows carry valid_from = the load
--      day (2026-09-21) while the transactions referencing them go back to
--      2026-08-22, leaving 24,015 of 34,997 coupon-attributed items out of
--      window. Enabling now would red dbt_test_staging on a source defect, not a
--      model defect. Raised upstream as t_01b4fe4f (verisim).
--
-- Comparison is by calendar day (`::date`). The pre-t_7c8a145 version compared
-- transaction_dt (timestamptz) to valid_until (date), which promotes the date to
-- midnight and flags every purchase made on the last valid day. Measured on the
-- current data the two forms agree (24,015 rows either way) because the
-- violations are whole-month offsets, but the day form is the intended rule.

select
    ti.item_id,
    ti.transaction_id,
    ti.coupon_id,
    t.transaction_dt,
    c.valid_from,
    c.valid_until
from {{ ref('stg_pos_transaction_items') }} ti
join {{ ref('stg_pos_transactions') }}     t  on t.transaction_id = ti.transaction_id
join {{ ref('stg_pos_coupons') }}          c  on c.coupon_id      = ti.coupon_id
where ti.coupon_id is not null
  and t.transaction_dt::date not between c.valid_from and c.valid_until
