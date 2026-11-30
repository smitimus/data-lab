{{ config(severity='error', tags=['post_marts']) }}

-- E2E Revenue Consistency Test
-- Verifies that revenue totals match across all data layers.
-- Returns rows on failure (any mismatch > $1.00 tolerance).
-- A passing test returns 0 rows.
-- 'post_marts' tag: refs mart_daily_revenue, so this must run AFTER
-- run_marts (dbt-test-staging raced mid-rebuild on fresh reseeds — e2e 2026-09-06).

with

-- Revenue totals at each layer
layer_totals as (
    select
        'raw_pos.transactions' as layer,
        coalesce(sum(cast(total as numeric)), 0) as total_revenue
    from {{ source('raw_pos', 'transactions') }}

    union all

    select
        'staging.stg_pos_transactions',
        coalesce(sum(total), 0)
    from {{ ref('stg_pos_transactions') }}

    union all

    select
        'mart.mart_daily_revenue(pos_revenue)',
        coalesce(sum(pos_revenue), 0)
    from {{ ref('mart_daily_revenue') }}

    union all

    select
        'mart.mart_daily_revenue(total_revenue)',
        coalesce(sum(total_revenue), 0)
    from {{ ref('mart_daily_revenue') }}
),

-- Check: raw staging should match raw source (API data is raw, staging is cleaned)
raw_vs_staging as (
    select 'raw_vs_staging_total_mismatch' as check_name,
           (select total_revenue from layer_totals where layer = 'raw_pos.transactions') as expected,
           (select total_revenue from layer_totals where layer = 'staging.stg_pos_transactions') as actual,
           abs(
               (select total_revenue from layer_totals where layer = 'raw_pos.transactions') -
               (select total_revenue from layer_totals where layer = 'staging.stg_pos_transactions')
           ) as difference
    having abs(
        (select total_revenue from layer_totals where layer = 'raw_pos.transactions') -
        (select total_revenue from layer_totals where layer = 'staging.stg_pos_transactions')
    ) > 1.00
),

-- Check: mart pos_revenue should match staging total
mart_vs_staging as (
    select 'mart_vs_staging_revenue_mismatch' as check_name,
           (select total_revenue from layer_totals where layer = 'staging.stg_pos_transactions') as expected,
           (select total_revenue from layer_totals where layer = 'mart.mart_daily_revenue(pos_revenue)') as actual,
           abs(
               (select total_revenue from layer_totals where layer = 'staging.stg_pos_transactions') -
               (select total_revenue from layer_totals where layer = 'mart.mart_daily_revenue(pos_revenue)')
           ) as difference
    having abs(
        (select total_revenue from layer_totals where layer = 'staging.stg_pos_transactions') -
        (select total_revenue from layer_totals where layer = 'mart.mart_daily_revenue(pos_revenue)')
    ) > 1.00
),

-- Check: revenue formula consistency
-- total = subtotal + tax - coupon_savings - deal_savings
--
-- WHY THE NULLS ARE NAMED EXPLICITLY (t_9d870135)
-- This is the third guard of the t_62835c48 family, and it had the same quiet-green
-- shape: a NULL operand makes `subtotal + tax - ...` NULL, the `where abs(...)`
-- filter drops the row, and the test reports 0 bad rows without ever reconciling
-- that header. The coalesces on coupon_savings/deal_savings did NOT help — a NULL
-- `subtotal`, `tax` or `total` short-circuited the whole subtraction before them.
--
-- The contract is the SOURCE's: verisim `pos.transactions` declares subtotal, tax and
-- total `NOT NULL`, and coupon_savings / deal_savings `NOT NULL DEFAULT 0`
-- (verisim-grocery `grocery/generator/schema.sql`). The raw landzone is nullable TEXT
-- (dlt builds every column that way), so the contract binds at staging — the same
-- argument as `assert_transaction_totals_balance.sql`, which owns this formula at
-- header grain and names the transaction. `models/staging/staging.yml` carries the
-- matching `not_null` tests on stg_pos_transactions.
--
-- Measured 2026-11-30 before the change: 0 NULLs in all five columns on both slots
-- (110,287 headers on test/107, 113,767 on dev/106) — a latent fail-open, not a live
-- one. Proven loud by mutating one completed header inside a rolled-back transaction:
-- pre-fix predicate 0 rows, this predicate 1 row.
--
-- The coalesces are gone on purpose: a NULL coupon_savings is a violation of the
-- contract and must be REPORTED, not folded into a zero that makes the row balance.
formula_check as (
    select 'total_formula_mismatch' as check_name,
           count(*) as bad_count
    from {{ ref('stg_pos_transactions') }}
    where subtotal is null
       or tax is null
       or coupon_savings is null
       or deal_savings is null
       or total is null
       or abs(total - (subtotal + tax - coupon_savings - deal_savings)) > 0.01
    having count(*) > 0
),

-- Check: line_total formula consistency
-- line_total = quantity * unit_price - discount
-- (discount is the dollar amount off the LINE, not per-unit: verisim d7f9942 /
-- t_dc3748b7. The quantity multiplies the price only, never the discount.)
--
-- Same null discipline as formula_check (t_9d870135): all four operands are NOT NULL
-- at the source (`pos.transaction_items`), the staging YAML carries `not_null` on
-- every one of them, and a NULL must be reported rather than coalesced into a zero
-- that happens to balance. Measured 0 NULLs in all four columns on both slots
-- (502,286 lines on test/107, 508,366 on dev/106) when this landed.
line_total_formula_check as (
    select 'line_total_formula_mismatch' as check_name,
           count(*) as bad_count
    from {{ ref('stg_pos_transaction_items') }}
    where line_total is null
       or quantity is null
       or unit_price is null
       or discount is null
       or abs(line_total - (quantity * unit_price - discount)) > 0.01
    having count(*) > 0
)

-- Combine all failures
select check_name, expected, actual, difference, null::bigint as bad_count
from raw_vs_staging

union all
select check_name, expected, actual, difference, null
from mart_vs_staging

union all
select check_name, null, null, null, bad_count
from formula_check

union all
select check_name, null, null, null, bad_count
from line_total_formula_check
