-- ERROR tier since t_0410bc7a (2026-12-04). The promotion note this replaces
-- (t_03a3b9fd, re-measured t_063a3625 on 2026-11-16) kept the guard at warn for
-- one reason: test/107's source had been written by a pre-t_4df9f782 generator,
-- so an error tier would have failed that slot's dbt gate over its SOURCE data
-- rather than over this model. Both slots now run a generator that carries the
-- chain writer (verisim 1.3.8, /app/generator/models/pos.py sha256 574b72fc…)
-- and both ledgers have been through the documented one-shot repair
-- (verisim/grocery/scripts/fix_loyalty_balance_after_source.sql). Measured
-- immediately before and after that repair, on both slots:
--
--     slot      source HARD-42        HARD-43     this test
--     dev/106    25,236 -> 0          295 -> 0    363 -> 0
--     test/107   38,387 -> 0          291 -> 0    287 -> 0
--
-- HARD-42/HARD-43 are the source-side assertions in the generator's
-- cross-schema integrity suite. The pre-repair counts are what a data dir
-- written by the OLD writer leaves behind: each of the two slots had been
-- reseeded (2026-11-23 / 2026-11-29) by an image that predated the chain writer,
-- which anchored ~300 members' backfilled rows on a balance their surviving
-- ledger could not express. A source that has never been repaired still reads
-- red here, which is the point of the tier: a green run now means the chain is
-- actually consistent, not that the assertion is asleep.
--
-- THE ORDER IS (transaction_dt, pt_id) — the ledger's ONE canonical order
-- (verisim t_4df9f782). A ledger row carries no timestamp of its own: its
-- instant is its parent transaction's transaction_dt, and pt_id breaks ties
-- only INSIDE one instant. That tie is now meaningful: the generator hands
-- pt_ids out in write order within a batch (random 96 high bits, counting low
-- 32), so a ticket's redemption row sorts before its earn row.
--
-- The header this replaces (t_ccbf19f0) tie-broke same-instant rows on
-- points_balance_after — i.e. it sorted by the very value it was checking, so
-- ordering by the stored balance reproduced the writer's own accumulation and
-- HID the defect. Measured on dev/106's 2026-11-16 data dir, same rows, before
-- and after the source repair:
--
--     dir state                  balance tiebreak   canonical (dt, pt_id)
--     unrepaired source          16                 778
--     repaired source            558                0
--
-- The repaired column is the one that matters: on clean data the old tiebreak
-- MANUFACTURES 558 failures, which is why the old header's "the ordering cannot
-- be exact, do not tighten it" advice is retracted. The source gained the
-- monotonic write order it asked for, and it derives the chain in that same
-- order.
--
-- The opening-balance row (reason = 'bonus', transaction_id IS NULL) is
-- pre-history: it has no transaction_dt, so the join drops it and the check
-- starts at each member's first priced transaction. A per-member CONSTANT
-- shift of the whole chain is invisible to a pairwise test by construction;
-- the absolute form (balance_after = running SUM from zero) is asserted on the
-- source side by HARD-42 in the generator's cross-schema integrity suite.
--
-- The residual class, if a repaired dir ever shows breaks: a row whose parent
-- transaction is not in stg_pos_transactions cannot be placed, so its
-- neighbours are compared across a gap. `raw_pos` is ingested behind the
-- source BY DESIGN (`grocery_complete_pipeline`, `0 */6 * * *`), so this class
-- is usually NOT empty. Measured on dev/106 at 2026-12-04 09:08 EST: 332
-- staging ledger rows had no parent — 299 `reason = 'bonus'` opening rows
-- (`transaction_id IS NULL`, pre-history) and 33 written rows (32 `purchase`,
-- 1 `tier_upgrade`) whose parent transaction exists in the source's
-- `pos.transactions` but had not yet reached `raw_pos.transactions` (staging
-- max `transaction_dt` 06:57:46 vs source max created 09:07:39). The inner join
-- drops all 33, and each is its member's LATEST ledger row at source, i.e. a
-- chain tail with no successor to strand; HARD-42 asserts the absolute form at
-- source. Measure this class per dir rather than quoting a constant: it tracks
-- the ingest window, not data quality.
--
-- THE OTHER CAUSE OF A BREAK IS RETENTION (t_8c0c6bbf), and it is the one to rule
-- out first. `grocery_retention` prunes this ledger by its parent's age, and until
-- the chain rule landed it could take an INTERIOR row: a return dated inside the
-- window holds the transaction it refunds, so that row is held while the member's
-- next purchase (in a wholly old family) is deleted. Measured on dev/106
-- 2026-12-07: 495 rows taken, 188 reported here — 92 of them still in raw (the
-- EDW's window is a day wider) and 96 from earlier nights. A break in this test is
-- therefore either a real source break or a retention regression: check
-- `ops.retention_runs` for a delete in the affected band and docs/RETENTION.md
-- §3d before assuming the source is wrong. Once a hole exists it cannot be
-- reconciled from the EDW — only the documented source repair
-- (`verisim/grocery/scripts/fix_loyalty_balance_after_source.sql`) restores the
-- reduction, because the chain is re-derived from the rows that remain.
{{ config(severity='error') }}

-- For each member's loyalty point transactions in chronological order,
-- balance_after must equal previous balance_after + points_earned - points_redeemed.
-- Returns rows on failure (dbt fails if any rows returned).
--
-- WHY THE NULLS ARE NAMED (t_9d870135 sweep). `prev_balance is not null` is a real
-- carve-out — a member's first priced row has no predecessor — but it used to be the
-- ONLY null handling in the predicate, so a NULL points_earned / points_redeemed /
-- points_balance_after made the `abs(...)` NULL and the row was filtered out of the
-- guard rather than reported. All three are NOT NULL at the source
-- (`pos.loyalty_point_transactions`, earned/redeemed DEFAULT 0), raw is nullable TEXT,
-- and staging.yml now carries `not_null` on each so the two fire together. Measured
-- 2026-11-30: 0 NULLs in all three columns on both slots (45,569 ledger rows on
-- test/107, 46,792 on dev/106).

with ordered as (
    select
        lpt.pt_id,
        lpt.member_id,
        t.transaction_dt,
        lpt.points_earned,
        lpt.points_redeemed,
        lpt.points_balance_after,
        lag(lpt.points_balance_after) over (
            partition by lpt.member_id
            -- the ledger's canonical order: instant, then the writer's pt_id
            order by t.transaction_dt, lpt.pt_id
        ) as prev_balance
    from {{ ref('stg_pos_loyalty_point_transactions') }} lpt
    join {{ ref('stg_pos_transactions') }} t on t.transaction_id = lpt.transaction_id
)

select pt_id, member_id, transaction_dt,
       points_earned, points_redeemed, points_balance_after,
       prev_balance,
       (prev_balance + points_earned - points_redeemed) as expected_balance
from ordered
where prev_balance is not null
  and (
        points_earned is null
     or points_redeemed is null
     or points_balance_after is null
     or abs(points_balance_after - (prev_balance + points_earned - points_redeemed)) > 0
      )
