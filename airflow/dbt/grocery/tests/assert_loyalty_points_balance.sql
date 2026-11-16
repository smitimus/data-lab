-- Soft tier (t_03a3b9fd), and it has to stay soft (re-measured t_ccbf19f0,
-- dev/106, 2026-11-16). Do NOT try to make this exact with a better tiebreaker —
-- the ordering below cannot be exact, and the reason is not the one the old
-- header gave.
--
-- MEASURED on dev/106 that day: 546 breaks / 34,351 chain pairs (1.59 %), every
-- one of them purchase→purchase, and only 41 (7.5 %) of those on a same-instant
-- pair. So "same-tick ordering ambiguity" describes a twelfth of the residue, not
-- the bulk of it. The bulk is the generator's write-time balance: balance_after
-- is committed_sum + pending + points_earned evaluated when the row is WRITTEN,
-- so a row re-written by a backfill/re-fill measures a committed sum that does
-- not contain the rows a later pass inserts for an earlier business day.
-- Evidence for that reading, same measurement: comparing all consecutive pairs,
-- balance_after - prev_balance = points_earned - points_redeemed holds on
-- 33,805/34,351 pairs under transaction_dt order (98.4 %) but on only
-- 26,959/34,351 under created_at order (78.5 %) — i.e. the column tracks the
-- business clock closely, so this is NOT insertion-order drift, it is the
-- committed-sum window.
--
-- Redemptions add a further class: once points can be spent, a member with two
-- tickets in one tick can sort out of order even though the source writes a
-- ticket's redemption row before its earn row. An exact chain needs a monotonic
-- sequence on pos.loyalty_point_transactions, i.e. a source schema change — file
-- a verisim card for that rather than tightening this heuristic. Note the
-- upstream measurement of the new class compares two DIFFERENT data dirs
-- (107/10,119 on the post-change dir vs 7,313/800,488 on a pre-change one), so it
-- does not isolate the added class; re-measure after a slot runs a redemption-
-- writing build before quoting any ratio.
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
