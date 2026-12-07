{{ config(severity='error') }}

-- assert_transaction_header_matches_lines  (data-lab t_07b441e4, from t_713d0342)
--
-- THE DEFECT THIS GUARDS
-- A POS transaction header carries money (subtotal, coupon_savings, deal_savings)
-- that is the sum of its LINES. Until this file there was no assertion that the two
-- agree: `assert_transaction_totals_balance` only checked the header against itself
-- (`total = subtotal + tax - coupon - deal`) and `assert_line_totals_balance` only
-- checked each line against itself (`line_total = quantity*unit_price - discount`).
-- A header whose lines were partly deleted satisfied both, so the EDW stayed GREEN
-- on data that cannot be true. On 2026-11-30 that is exactly what happened on
-- test/107: retention deleted 23 of the 24 line items under 5 transactions and left
-- `a640fd4a` reporting subtotal 14.74 against a single surviving line of 7.82
-- (docs/RETENTION.md §3c). The only guard that saw it was verisim's `SEMA-33` — a
-- check in the WRONG REPO, reporting on data-lab's damage.
--
-- A broken source is not a dbt error. An EDW that reports success on a header that
-- cannot be true is: it is the layer that claims to have reconciled the source, and
-- every mart, chart and metric built on it inherits the lie. So this is
-- `severity='error'` and it fails the build.
--
-- THE TWO IDENTITIES (verisim SEMA-33, verbatim in intent — not `coupon + deal`)
--
--     sum(line_total) = subtotal - coupon_savings - deal_savings
--     sum(discount)   = sum(quantity * unit_price) - sum(line_total)
--
-- `transactions.subtotal` keeps its old meaning — the line net BEFORE the
-- transaction-level coupon/deal — and `transaction_items.discount` is LINE money,
-- not a per-unit amount (verisim d7f9942, t_dc3748b7). Together the two identities
-- say no discount money exists on the header alone. The second one is deliberately
-- NOT `sum(discount) = coupon_savings + deal_savings`: a scenario-activated
-- department promotion is a line discount with no header column of its own, and it
-- must not fail this test.
--
-- WHY THE MONEY IS ROUNDED PER LINE, THEN SUMMED
-- The source stores money in cents per line (`pos.transaction_items.line_total` is
-- rounded), while `stg_pos_transaction_items` RE-DERIVES line_total as
-- `quantity*unit_price - discount` without rounding. Summing that unrounded
-- derivation lets sub-cent residue accumulate past a cent on long baskets: measured
-- on test/107 before this test landed, `2cc2ee43` (2026-10-30, 15 lines) summed to
-- 265.28 against a subtotal of 265.30 — a 2-cent "failure" that is dbt's own
-- precision, not a missing line. Rounding each line to cents before summing asks the
-- question the source actually answers, and leaves the deleted-line signal intact
-- (a deleted line loses its whole amount, not a fraction of a cent).
--
-- The tolerance is 0.005, not the 0.01 SEMA-33 uses: these are exact cent values in
-- `numeric`, so a one-cent disagreement is exactly 0.01 and `> 0.01` would let it
-- through. 0.005 is the cent grain. Measured on both slots 2026-11-30: `discount` and
-- `unit_price` are always whole cents (0 sub-cent rows of 502,286 on test/107 and
-- 508,366 on dev/106); only `quantity` is fractional (45,247 / 37,707 weighed lines).
--
-- One honest caveat: while `line_total` is DERIVED as `quantity*unit_price - discount`
-- in staging, the second identity is near-tautological by construction — it can only
-- disagree through rounding. Keep it anyway: it is what a future staging change that
-- sources `line_total` from the source (or a source whose `discount` stops explaining
-- its line) breaks first, and it keeps this file a readable mirror of SEMA-33 rather
-- than half of it.
--
-- WHAT IS NOT ASSERTED, AND WHY
--  * Rows dated before the `pos_header_lines_since` var (default 2026-10-30). Not a
--    convenience: retired history on dev/106 dated 2026-10-24..29 predates the
--    family-granularity fix (`3830a7b`) and was damaged by the pre-fix retention
--    path. Those families are held residue that clears as each holding return ages
--    out — measured 2026-12-07: 60 headers left, one `pos.returns` each, dated
--    2026-11-06..2026-11-11 (max 11-11 23:30:00-05), so the source's last run for
--    the band is 2026-12-13 and the EDW's copy (32-day window) goes on the
--    2026-12-14 run (docs/RETENTION.md §3c) — so re-asserting them today would red
--    the dev slot for a defect that is understood and on a schedule. Measured
--    2026-11-30: 409 offenders at `1900-01-01` on dev/106, 0 on test/107, and 0
--    defective families dated on or after 2026-10-30 on either slot. Set the var to
--    `1900-01-01` on a slot whose history is clean — test/107 after its repair —
--    and on dev/106 only after the 2026-12-14 EDW retention run and only if this
--    test reports 0 at `1900-01-01` (it reports 75 on 2026-12-07, so it is not gone
--    yet). `dbt_project.yml` carries the full condition and the band composition.
--  * Today (`transaction_date < current_date`). A day still being ingested can
--    legitimately hold a header before its lines (dev/106 carried one such 11-30
--    header, and no line for it in `raw_pos` either — ingest lag, not deletion), and
--    retention only ever targets the OLD end of the window, so nothing this test
--    exists to catch can land on today. Same completed-day scope as
--    `assert_timeclock_pairs`, same as SEMA-33.
--  * A header that lost ALL of its lines. The join is inner, so such a header is not
--    returned — SEMA-33 has the same shape. Measured on both slots 2026-11-30: 0
--    completed headers without lines (the single one is today's in-flight header
--    above). Retention deletes a family whole, so that header goes with its lines.
--
-- NULL HEADER MONEY IS ASSERTED, NOT SKIPPED (t_62835c48)
-- The three header columns this test subtracts are NOT NULL at the source — verisim
-- `pos.transactions` declares `subtotal NUMERIC(10,2) NOT NULL`,
-- `coupon_savings ... NOT NULL DEFAULT 0`, `deal_savings ... NOT NULL DEFAULT 0`
-- (verisim-grocery `grocery/generator/schema.sql`). The EDW's raw landzone cannot carry
-- that constraint: dlt's `_ensure_table` makes every raw column nullable TEXT, so
-- `stg_pos_transactions` casts `::numeric` and nothing upstream promises a value.
--
-- Without the three `is null` arms below, a NULL on any of them makes
-- `abs(line_net - (subtotal - coupon_savings - deal_savings)) > 0.005` NULL, which is
-- not true — the row is filtered out and the test passes on a header it never
-- reconciled. `severity='error'` cannot fire on a row the `where` clause never
-- returned; that is the same quiet green this file exists to close, one column over.
-- (Measured 2026-11-30: 0 such rows on both slots — 110,230 completed headers on
-- test/107, 113,714 on dev/106 — so it was latent, not live.)
--
-- So the contract is explicit on both sides: the `is null` arms here return the row as
-- a failure (with its NULL visible in the output, rather than compared as a fabricated
-- zero), and `models/staging/staging.yml` carries `not_null` data_tests on the same
-- three columns so `dbt test --select stg_pos_transactions` fails on the same mutation.

with headers as (
    select
        transaction_id,
        transaction_date,
        subtotal,
        coupon_savings,
        deal_savings
    from {{ ref('stg_pos_transactions') }}
    where transaction_date >= '{{ var("pos_header_lines_since") }}'::date
      and transaction_date < current_date
),

lines as (
    select
        transaction_id,
        count(*)                                        as line_count,
        round(sum(round(line_total, 2)), 2)             as line_net,
        round(sum(coalesce(discount, 0)), 2)            as line_discount,
        round(sum(round(quantity * unit_price, 2)), 2)  as line_gross
    from {{ ref('stg_pos_transaction_items') }}
    group by transaction_id
)

select
    h.transaction_id,
    h.transaction_date,
    h.subtotal,
    h.coupon_savings,
    h.deal_savings,
    l.line_count,
    l.line_net,
    l.line_discount,
    l.line_gross,
    round(h.subtotal - h.coupon_savings - h.deal_savings, 2) as expected_line_net,
    round(l.line_gross - l.line_net, 2)                      as expected_line_discount
from headers h
join lines l on l.transaction_id = h.transaction_id
where h.subtotal is null
   or h.coupon_savings is null
   or h.deal_savings is null
   or abs(l.line_net - (h.subtotal - h.coupon_savings - h.deal_savings)) > 0.005
   or abs(l.line_discount - (l.line_gross - l.line_net)) > 0.005
