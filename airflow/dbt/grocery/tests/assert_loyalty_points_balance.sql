-- Soft tier (t_03a3b9fd), and it has to stay soft (re-measured t_ccbf19f0,
-- dev/106, 2026-11-16, after verisim a23133b started writing
-- `reason='redemption'` ledger rows). Do NOT try to make this exact with a
-- better tiebreaker — the ordering below cannot be exact, and the reason is not
-- the one the old header gave.
--
-- MEASURED on dev/106's CURRENT dir — a fresh 30-day backfill regenerated
-- 2026-11-16 13:10 EST, 35,071 ledger rows over 31 business days including 704
-- redemption rows: 33 breaks / 29,428 chain pairs (0.11 %), 16 of them (48 %) on
-- a same-instant pair. Class split: purchase→purchase 17, purchase→redemption
-- 11, redemption→purchase 3, purchase→tier_upgrade 1, redemption→redemption 1 —
-- so redemptions are implicated in 15 of the 33 (45 %) now that the source
-- writes them, and the pre-existing purchase→purchase class is 17 (52 %).
-- The two clocks still separate the cause: balance_after - prev_balance =
-- points_earned - points_redeemed holds on 29,395/29,428 pairs under
-- transaction_dt order (99.9 %) but on only 28,193/29,727 (94.8 %) under
-- created_at order — the column tracks the business clock, so this is NOT
-- insertion-order drift.
--
-- The residue is the generator's write-time balance: balance_after is
-- committed_sum + pending + points_earned evaluated when the row is WRITTEN, so
-- a row re-written by a backfill/re-fill measures a committed sum that does not
-- contain the rows a later pass inserts for an earlier business day. Per-dir
-- numbers move a lot with how the dir was generated: the PRE-reseed dir on this
-- same slot measured 546 breaks / 34,351 pairs (1.59 %), all
-- purchase→purchase, of which 41 (7.5 %) were same-instant. Quote the dir
-- alongside any ratio, and never compare ratios across dirs.
--
-- Redemptions add the class above: once points can be spent, a member with two
-- tickets in one tick can sort out of order even though the source writes a
-- ticket's redemption row before its earn row (measured: all 704 redemption rows
-- have a same-instant earn row). An exact chain needs a monotonic sequence on
-- pos.loyalty_point_transactions, i.e. a source schema change — file a verisim
-- card for that rather than tightening this heuristic. The upstream 107/10,119
-- vs 7,313/800,488 comparison is two DIFFERENT dirs and does not isolate the
-- added class; the split above does.
{{ config(severity='warn') }}

-- For each member's loyalty point transactions in chronological order,
-- balance_after must equal previous balance_after + points_earned - points_redeemed.
-- Returns rows on failure (dbt fails if any rows returned).
--
-- NOTE: pt_id is gen_random_uuid() — NOT insertion order. We join the parent
-- transaction to get transaction_dt for reliable ordering.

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
            -- tiebreaker: when two transactions share the same transaction_dt (same
            -- backfill tick), the one with the lower balance_after was processed first
            order by t.transaction_dt, lpt.points_balance_after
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
  and abs(points_balance_after - (prev_balance + points_earned - points_redeemed)) > 0
