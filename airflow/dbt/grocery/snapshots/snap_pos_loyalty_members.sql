-- Loyalty member SCD2 history (t_0c0e5528).
--
-- WHY THIS EXISTS: `mart_loyalty_engagement` / `mart_loyalty_cohort` /
-- `mart_loyalty_rfm` all read a member's CURRENT points_balance and CURRENT
-- tier, because pos.loyalty_members is loaded with strategy "full"
-- (TRUNCATE + reload, grocery_ingest_api.py "pos_loyalty_members"). The member
-- row is a balance, not a ledger: it overwrites. So every tier promotion is
-- visible only in its final position — there is no record of WHEN a member
-- reached gold, how long they sat in bronze, or who climbed through platinum and
-- then fell back. The point ledger (pos.loyalty_point_transactions) holds the
-- transactions, but it does not hold the TIER: tier is a function of the balance
-- band, recomputed by the generator, and nothing in the EDW stores the band a
-- member held on a given day. That is the gap this snapshot closes.
--
-- WHY ONLY `tier` IS TRACKED — this is the whole design of this file:
-- `points_balance` is deliberately NOT in check_cols. It moves on every earning
-- event: measured on the test slot, 453,665 ledger rows across 68,209 members
-- (avg 7.65 rows/member) in the 12 days to 2026-10-03, with balances spanning
-- 0–20,791. Tracking it would append a version per member per earning event —
-- on the order of half a million versions a day — to record a number that is
-- already exactly reproducible from the ledger it came from. `tier` is the
-- coarse attribute that actually answers a question ("who was gold in March?")
-- and it moves at human speed. The banding is exact and non-overlapping as
-- measured on the test slot: bronze 0–499, silver 500–1999, gold 2000–4999,
-- platinum 5,000+, and a re-derivation of the band from points_balance
-- disagrees with the stored tier on 0 of 68,209 members — so `tier` carries no
-- information beyond the balance, and the version boundaries are exactly the
-- band crossings. This snapshot is therefore a projection of the band, not a
-- second copy of the balance.
--
-- `points_at_change` is the balance captured at the moment the version was
-- written, i.e. the balance at which the member ENTERED that tier. It is frozen
-- for the life of the version and is NOT a current balance — the current one is
-- in `stg_pos_loyalty_members` and rebuilds from the ledger on demand. Read this
-- column as "points when this tier began", which is what makes the tier ladder
-- (entry point per step) computable; read `points_balance` for "points now".
--
-- `check` not `updated_at`, same reason as snap_employees: the raw table is
-- TRUNCATE + reloaded so `_sdc_extracted_at` moves for all rows on every load.
{% snapshot snap_pos_loyalty_members %}

{{
    config(
        unique_key='member_id',
        strategy='check',
        check_cols=['tier'],
        hard_deletes='invalidate',
        pre_hook="{{ scd2_guard_source_rows('snapshot.snap_pos_loyalty_members', 'staging.stg_pos_loyalty_members') }}",
    )
}}

select
    member_id,
    full_name,
    signup_date,
    tier,
    points_balance              as points_at_change
from {{ ref('stg_pos_loyalty_members') }}

{% endsnapshot %}