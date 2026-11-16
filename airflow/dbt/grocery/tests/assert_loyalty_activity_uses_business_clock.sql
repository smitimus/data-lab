{{ config(severity='error', tags=['post_marts']) }}

-- assert_loyalty_activity_uses_business_clock
--
-- WHY THIS EXISTS (t_7b8b7610)
-- int_loyalty_enriched.activity_date was built from the point transaction's
-- created_at, which is the WRITE clock. On a single-pass backfill -- verisim
-- writes 30 days of events in one pass -- every event lands on the day the
-- backfill ran, so the whole activity series collapsed onto one date. Measured
-- dev/106 2026-11-16: 1 distinct activity_date over 35,071 rows, while the
-- ledger's own transaction_date spanned 31 business days.
--
-- Nothing failed. mart_loyalty_rfm.recency_days was 0 for all 5,344 members with
-- activity (a real, ordinary 0 -- not all-zero, not all-NULL), last_activity_date
-- was a constant, active_days was 0..1, and mart_loyalty_engagement.is_active_90d
-- was TRUE for every member with any point event. Every generic test class --
-- not_null, unique, accepted_values, relationships -- is blind to a column that is
-- internally consistent and semantically degenerate. The audit's column profile
-- (data-tests/) is what saw it, as `constant`.
--
-- So this test pins the CONTRACT the models now document, in the two directions
-- that can silently rot:
--
--   .business_clock_used   a row WITH a parent POS transaction must carry that
--                          transaction's date. This is the assertion that fails
--                          the instant activity_date reverts to created_at (or a
--                          future ingest starts writing events under their write
--                          day). It is not data-dependent: every parented row has
--                          both dates available.
--   .fallback_is_bonus     a row on the write clock must be one with NO parent
--                          transaction, and on this ledger that is exactly
--                          reason='bonus'. A different reason falling back would
--                          mean the join lost a parent, which is a defect wearing
--                          the fallback's clothes.
--   .clock_label_honest    activity_clock must agree with the join: 'business'
--                          iff transaction_id is not null. A label computed from a
--                          literal is only testable for contract, and this is the
--                          contract (t_50b80fd1 lesson: a derived flag can only be
--                          tested for consistency, never for truth).
--   .rfm_snapshot_is_business
--                          mart_loyalty_rfm.snapshot_date must be ONE value and
--                          equal to the ledger's newest business day, i.e. the
--                          newest parented transaction_date. This is what pins the
--                          AS-OF reference: reverting it to max(activity_date)
--                          passes while the write clock is excluded and starts
--                          lying the moment a later write-day row appears, so the
--                          definition is asserted rather than left to review.
--   .rfm_recency_arithmetic
--                          recency_days must be snapshot_date - last_activity_date
--                          and NULL exactly where there is no activity. Pins the
--                          published arithmetic so a partial revert (fixing the
--                          model but leaving the mart on the old reference) is
--                          caught by an assertion instead of by a reader.
--
-- ZERO ROWS ON A HEALTHY LAYER, INCLUDING AN EMPTY ONE: every check is
-- `actual <> expected` with both sides computed from the same data, so a slot with
-- no members or no point events passes rather than breaches (same shape as
-- assert_loyalty_marts_reconcile.sql). A test that can only pass on populated data
-- is a test that goes red for the wrong reason on every fresh slot. The final
-- `where actual <> expected` is load-bearing rather than decorative: each branch is
-- a bare count(*), and a bare aggregate returns ONE ROW even when its WHERE matched
-- nothing, so without it every healthy run reported five "breaches" reading 0 vs 0.
-- Measured on the first version of this file: PASS=425 ERROR=1, 5 rows, all 0.
--
-- TEETH (measured on dev/106, 2026-11-16, by substituting only the ref() — the
-- rest of each predicate verbatim in psql, with the shipped state as the control
-- reading 0 on all five arms):
--
--   business_clock_used      33,956 when activity_date is reverted to activity_ts::date
--                            (34,772 parented rows minus the 816 whose transaction
--                            really happened on the write day)
--   fallback_is_bonus          299 when a non-bonus row is left without a parent
--   clock_label_honest      34,772 with every parented row labelled
--                            write_clock_fallback, 299 with the fallback labelled business
--   snapshot_is_business         1 with the ledger's newest business day moved one day
--                            earlier, and 1 with two as-of values in one mart. NOTE:
--                            this arm CANNOT fire on a dir whose last write day is
--                            also its last business day (measured lag: 0 days) --
--                            it guards the definition, and the definitions it can
--                            see are the two above.
--   recency_arithmetic       9,482 with recency_days forced to a literal 0 on a
--                            fixed model, 5,135 with a no-activity member's NULL
--                            recency coerced to 0.
--
-- `post_marts` tag: refs mart models, so it must run AFTER run_marts (the staging
-- test task excludes the tag). Same contract as the sibling asserts.

with ledger as (
    select
        transaction_id,
        transaction_date,
        activity_date,
        activity_clock,
        reason
    from {{ ref('int_loyalty_enriched') }}
),

ledger_span as (
    select
        max(transaction_date) as newest_business_day,
        count(*)              as rows
    from {{ ref('int_loyalty_enriched') }}
),

rfm as (
    select
        snapshot_date,
        last_activity_date,
        recency_days
    from {{ ref('mart_loyalty_rfm') }}
),

rfm_snapshot as (
    select
        count(distinct snapshot_date) as distinct_snapshots,
        min(snapshot_date)            as snapshot_date
    from {{ ref('mart_loyalty_rfm') }}
),

breaches as (

    -- 1. every parented event carries its transaction's business date
    select 'int_loyalty_enriched.business_clock_used' as check_name,
           count(*)::bigint                           as actual,
           0::bigint                                  as expected
    from ledger
    where transaction_id is not null
      and activity_date is distinct from transaction_date

    union all

    -- 2. the write clock is only used where there is no parent transaction, and
    --    on this ledger that population is exactly reason='bonus'
    select 'int_loyalty_enriched.fallback_is_bonus',
           count(*)::bigint,
           0::bigint
    from ledger
    where transaction_id is null
      and reason is distinct from 'bonus'

    union all

    -- 3. the published label agrees with the join
    select 'int_loyalty_enriched.clock_label_honest',
           count(*)::bigint,
           0::bigint
    from ledger
    where activity_clock is distinct from
          case when transaction_id is not null then 'business'
               else 'write_clock_fallback' end

    union all

    -- 4. the RFM as-of is one value and it is the ledger's newest business day
    --    (a ledger with no parented event at all has no business day to compare
    --    against; rfm_snapshot.snapshot_date then falls back to the write clock,
    --    which is the documented fallback, so skip rather than breach)
    select 'mart_loyalty_rfm.snapshot_is_business',
           count(*)::bigint,
           0::bigint
    from rfm_snapshot s
    cross join ledger_span l
    where l.newest_business_day is not null
      and (s.distinct_snapshots <> 1 or s.snapshot_date is distinct from l.newest_business_day)

    union all

    -- 5. recency_days is the published arithmetic, and NULL exactly where the
    --    member has no activity at all
    select 'mart_loyalty_rfm.recency_arithmetic',
           count(*)::bigint,
           0::bigint
    from rfm
    where recency_days is distinct from
          case when last_activity_date is null then null
               else (snapshot_date - last_activity_date) end
       or (last_activity_date is null and recency_days is not null)

)

select check_name,
       actual,
       expected,
       actual - expected as difference
from breaches
-- Each branch is a bare count(*), and a bare aggregate returns ONE ROW even
-- when its WHERE matched nothing, so without this filter every healthy run
-- reports five "breaches" whose actual is 0. Measured: the first version of this
-- test returned 5 rows, PASS=425 ERROR=1, and every row read 0 vs 0 — the test
-- was asserting the healthy state and calling it a failure.
where actual <> expected
order by check_name
