{{ config(enabled=false) }}

-- Combo deals applied to transaction items must have been active at transaction
-- time. Catches deals used before valid_from or after valid_until.
-- Returns rows on failure (dbt fails if any rows returned).
--
-- DISABLED (t_77692c68). Until t_7c8a145 this file was `select 1 where false`,
-- i.e. a no-op: it could not fail, and because it lives in tests/ (no path
-- selector reaches it) it was in no DAG selection either, so it never even ran.
-- It now carries the real assertion but stays disabled because it cannot pass
-- yet. Re-enable (t_f0bdffaf) only when BOTH hold:
--   1. stg_pos_transaction_items.deal_id is populated — it is currently
--      hardcoded to `null::text` in models/staging/stg_pos_transaction_items.sql
--      even though raw_pos.transaction_items.deal_id has 10,870 non-null,
--      FK-valid values. With the column null the assertion below passes
--      vacuously, which is worse than being disabled.
--   2. raw_pos.combo_deals.valid_from/valid_until describe the window the deal
--      was actually usable in. Today all 4 deal rows carry valid_from
--      2026-09-19..2026-09-21 while the transactions referencing them go back to
--      2026-08-22, leaving 7,079 of 10,870 deal-attributed items out of window.
--      Enabling now would red dbt_test_staging on a source defect, not a model
--      defect. Raised upstream as t_01b4fe4f (verisim).
--
-- Comparison is by calendar day (`::date`): the pre-t_7c8a145 version compared
-- transaction_dt (timestamptz) to valid_until (date), which promotes the date to
-- midnight and flags every purchase made on the last valid day.

select
    ti.item_id,
    ti.transaction_id,
    ti.deal_id,
    t.transaction_dt,
    cd.valid_from,
    cd.valid_until
from {{ ref('stg_pos_transaction_items') }} ti
join {{ ref('stg_pos_transactions') }}      t  on t.transaction_id = ti.transaction_id
join {{ ref('stg_pos_combo_deals') }}       cd on cd.deal_id       = ti.deal_id
where ti.deal_id is not null
  and t.transaction_dt::date not between cd.valid_from and cd.valid_until
