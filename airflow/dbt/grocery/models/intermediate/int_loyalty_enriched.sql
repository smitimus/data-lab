-- Intermediate loyalty enrichment: one row per (member_id, activity_date, pt_id).
-- Grain: one row per (member_id, activity_date, pt_id) -- an event grain.
--
-- WHICH CLOCK activity_date IS MEASURED ON (t_7b8b7610)
-- activity_date is the BUSINESS day the event happened on: the parent POS
-- transaction's transaction_date. created_at is the WRITE clock, and on a
-- backfilled data dir -- verisim writes 30 days of events in one pass -- it
-- collapses the whole activity series onto the day the backfill ran. Measured
-- on dev/106, 2026-11-16, on a single-pass 30-day dir (2026-10-17..2026-11-16):
--
--   created_at::date        1 distinct day  (2026-11-16)          <- the old definition
--   transaction_date       31 distinct days (2026-10-17..2026-11-16)
--
-- Downstream that made mart_loyalty_rfm.recency_days 0 for all 5,344 members
-- with activity, last_activity_date a constant, active_days 0..1, and
-- mart_loyalty_engagement.is_active_90d true for every member with any point
-- event. Nothing failed: recency_days was not all-zero (it carried a real 0), it
-- was CONSTANT, which no not_null/unique/accepted_values test can see. The
-- audit's column profile reported it (data-tests/), and this column is why.
--
-- 34,772 of those 35,071 rows carry a parent transaction, so 34,772 rows now
-- carry their business date. The remaining 299 are reason='bonus' -- a points
-- grant with no POS transaction -- where created_at genuinely IS the only clock.
-- So the column is coalesce(t.transaction_date, pt.created_at::date) and
-- `activity_clock` publishes which arm each row took ('business' /
-- 'write_clock_fallback'), instead of leaving a reader to guess. Measured on the
-- same dir: 34,772 / 299, and the fallback population is EXACTLY the
-- null-transaction population (0 rows with neither, 0 non-bonus rows falling
-- back) -- asserted in tests/assert_loyalty_activity_uses_business_clock.sql.
--
-- activity_ts stays created_at::timestamptz: the WRITE instant, useful for
-- ingest lag and for the fallback rows, NOT a business timestamp. Do not read it
-- as "when the member was active" -- activity_date is that, and on a backfilled
-- dir it spans 31 days where activity_ts spans 106 minutes.
--
-- Source: stg_pos_loyalty_members, stg_pos_loyalty_point_transactions, stg_pos_transactions.
--
-- t_56298217: the point_txns join is an INNER join. It used to be a left join,
-- which emitted one all-null row for every member with no point event (1684 of
-- 54044 rows on the 2026-09-21 dev slot) -- rows that have no activity_date and
-- contradict the event grain documented above. The defect was invisible because
-- this model's schema entry was the block the marts.yml duplicate `data_tests`
-- key silently dropped, so no test ran against it. Both consumers
-- (mart_loyalty_rfm, mart_loyalty_engagement) build `activity` from this model
-- but start from the member list and coalesce, so removing the padding rows is
-- a no-op for them: verified per member over the same base table (max
-- activity_date, count(distinct activity_date), sum(points_earned),
-- sum(points_redeemed), count(*) filter (where tier_changed) -- 0 differences,
-- snapshot_date unchanged).
--
-- RFM note: recency/frequency/monetary are computed in mart_loyalty_rfm by aggregating
-- this event stream back up to member level.

{{ config(materialized='table') }}

with members as (
    select * from {{ ref('stg_pos_loyalty_members') }}
),

point_txns as (
    select * from {{ ref('stg_pos_loyalty_point_transactions') }}
),

transactions as (
    select
        transaction_id,
        member_id,
        transaction_date,
        total
    from {{ ref('stg_pos_transactions') }}
),

joined as (
    select
        m.member_id,
        m.tier                                            as current_tier,
        m.points_balance                                  as current_points_balance,
        m.signup_date,
        pt.pt_id,
        pt.transaction_id,
        pt.points_earned,
        pt.points_redeemed,
        pt.reason,
        pt.tier_changed,
        -- Business clock first; the write clock only where no POS transaction
        -- exists. See the header for the measurement and the fallback's size.
        coalesce(t.transaction_date, pt.created_at::date) as activity_date,
        pt.created_at::timestamptz                        as activity_ts,
        t.transaction_date,
        t.total                                           as transaction_total,
        -- Appended last so no existing column's ordinal position moves. Read the
        -- measure with this: 'write_clock_fallback' means the row's date came
        -- from created_at because it has no business instant.
        case
            when t.transaction_date is not null then 'business'
            else 'write_clock_fallback'
        end                                               as activity_clock
    from members m
    join point_txns pt on pt.member_id = m.member_id
    left join transactions t on t.transaction_id = pt.transaction_id
)

select * from joined
