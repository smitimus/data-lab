-- Soft tier (t_03a3b9fd, re-measured t_063a3625 on 2026-11-16 against a source
-- carrying verisim t_4df9f782). Kept at warn ON PURPOSE, with a stated trigger
-- for promotion: a source whose ledger chain has been reconciled reads 0 here
-- (dev/106: 778 -> 0 after the documented one-shot repair,
-- verisim/grocery/scripts/fix_loyalty_balance_after_source.sql), while a slot
-- still running a pre-t_4df9f782 writer is genuinely broken (test/107 on the
-- same day: 8,295 of 48,949 chain pairs, 16.9 %). Promoting to error today would
-- fail test/107's dbt gate over its SOURCE data, not over this model — promote
-- once every slot carries the chain writer or has been repaired, and do it in
-- the commit that records each slot's post-repair count.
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
-- HID the defect. Measured on dev/106, same rows, before and after the source
-- repair:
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
-- neighbours are compared across a gap. Measured 0 such rows on dev/106
-- (299 ledger rows have no parent, all of them opening bonus rows).
{{ config(severity='warn') }}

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
