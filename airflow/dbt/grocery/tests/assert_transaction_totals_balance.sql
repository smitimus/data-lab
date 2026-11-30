{{ config(severity='error') }}

-- Every transaction total must equal subtotal + tax - coupon_savings - deal_savings.
-- The discount fields represent reductions applied before the final total.
-- Returns rows on failure (dbt fails if any rows returned).
--
-- WHY THE NULLS ARE NAMED EXPLICITLY (t_62835c48)
-- This guard is built entirely from header columns. A NULL on ANY of them makes the
-- whole predicate NULL, not true, so `abs(total - (...)) > 0.01` would filter the row
-- out and the test would pass on a header it never actually reconciled. That is the
-- quiet-green class t_07b441e4 closed one test over: `severity='error'` never fires on
-- a row the `where` clause never returned.
--
-- The contract is NOT NULL, and it is the SOURCE's: verisim `pos.transactions` declares
-- `subtotal NUMERIC(10,2) NOT NULL`, `tax ... NOT NULL`, `coupon_savings ... NOT NULL
-- DEFAULT 0`, `deal_savings ... NOT NULL DEFAULT 0` and `total ... NOT NULL`
-- (verisim-grocery `grocery/generator/schema.sql`, pos.transactions). The EDW's raw
-- landzone cannot repeat that constraint — dlt's `_ensure_table` builds every raw
-- column as TEXT and nullable — so the assertion belongs here, at the first layer that
-- claims a typed, reconciled number. The four `is null` arms below are the guard's own
-- half of that contract; `models/staging/staging.yml` carries the `not_null` data_tests
-- on stg_pos_transactions so the two cannot disagree.
--
-- Measured 2026-11-30, before this change: 0 NULL header money columns on both slots
-- (of 110,230 completed headers on test/107 and 113,714 on dev/106) — so this is a
-- latent fail-open, not a live one. Proven loud by mutating one completed header inside
-- a rolled-back transaction: pre-fix predicate 0 rows, this predicate 1 row.

select transaction_id, subtotal, tax, coupon_savings, deal_savings, total,
       (subtotal + tax - coupon_savings - deal_savings) as expected_total
from {{ ref('stg_pos_transactions') }}
where subtotal is null
   or tax is null
   or coupon_savings is null
   or deal_savings is null
   or total is null
   or abs(total - (subtotal + tax - coupon_savings - deal_savings)) > 0.01
