{{ config(severity='error', tags=['post_marts']) }}

-- assert_loyalty_cohort_spend_reconciles
--
-- WHAT IT CATCHES. mart_loyalty_cohort LEFT JOINED stg_pos_loyalty_point_transactions
-- (one row per POINT EVENT) into the same group by as stg_pos_transactions (one row
-- per TRANSACTION). Those are two independent populations, so a member with T
-- transactions and P point events produced T*P rows, and every non-invariant
-- aggregate in that group by was multiplied by P. Measured on current staging
-- (CT107, 2026-10-04, avg 30.5 point events per member, max 69):
--
--     total_spend             84,801,379.99  vs  2,467,318.73 real   34.4x
--     lifetime_points_earned  97,468,265     vs  2,772,430   real   35.2x
--     tier_upgrades           45,779         vs  1,441       real   31.8x
--
-- That was published money: sm_loyalty_cohort.yml declares total_spend and
-- lifetime_points_earned with `agg: sum`, feeding 8 MetricFlow metrics including
-- total_lifetime_spend.
--
-- WHY A VALUE RECONCILIATION AND NOT A UNIQUENESS TEST. The fan-out happened INSIDE
-- one group by, so the model's GRAIN was always intact -- one row per member_id, 5,499
-- rows, all member_ids unique. Every row-count and uniqueness test in this project
-- passes on the fanned model; that is why the defect survived a layer that has been
-- rebuilt repeatedly. assert_mart_labor_cost_as_of_no_fanout.sql gets this right for
-- its case by comparing row counts, but its defect was a join that ADDED rows. A
-- within-group-by fan-out adds no rows, so the only test that can see it compares
-- VALUES against an independent computation of the same quantity. This is the
-- stronger version the precedent did not cover.
--
-- THE CONTROL IS NOT A SECOND OPINION, IT IS THE SAME INPUTS. mart_loyalty_rfm
-- computes monetary from stg_pos_transactions alone in a per-member CTE before it
-- joins (mart_loyalty_rfm.sql:33-41), so by construction it cannot fan out. Its own
-- model description states the relationship: "Monetary is per-member POS spend,
-- which is a different population from the points ledger the tier is derived from."
-- total_spend was ALWAYS meant to be the member's POS spend, so agreement with
-- rfm.monetary is the reconciliation target -- this is not the loyalty team
-- redefining what lifetime spend means.
--
-- WHY THE TOLERANCES ARE WHAT THEY ARE.
--   * coalesce(..., 0) on BOTH sides: mart_loyalty_cohort keeps a NULL total_spend
--     for a member with no transaction (the pre-fix model also published NULL there,
--     because sum() over no rows is NULL) while rfm.coalesce(monetary, 0) reports 0.
--     Without the coalesce every no-transaction member would be reported as a
--     failure and the test would be unusable.
--   * 0.01 rather than 0: the two marts round differently. total_spend is cast to
--     numeric(14,2) and rfm.monetary to numeric(14,2), but rfm's is the sum of an
--     uncast numeric and cohort's is the same sum re-rounded through a wider
--     intermediate. Comparing the two published columns allows one cent of drift;
--     a real fan-out is off by 34x, so nothing is lost.
--
-- `post_marts` tag: refs two mart models, so this must run AFTER run_marts
-- (dbt_test_staging excludes the tag). Same contract as the sibling asserts.

-- .total_spend      the money. The headline measure, published as agg: sum.
select
    'total_spend_vs_rfm_monetary'    as check_name,
    c.member_id,
    c.total_spend                   as cohort_value,
    r.monetary                      as control_value,
    c.total_spend - r.monetary      as difference
from {{ ref('mart_loyalty_cohort') }} c
join {{ ref('mart_loyalty_rfm') }} r
  on r.member_id = c.member_id
where abs(coalesce(c.total_spend, 0) - coalesce(r.monetary, 0)) >= 0.01

union all

-- .lifetime_points  the points ledger, against the same ledger aggregated per
-- member. int_loyalty_enriched would be the natural control here and is NOT used:
-- it was mid-rebuild and stale on the measuring slot (456,264 rows over 59,638
-- members against 5,499 in staging, ZERO member_ids in common), so pinning the
-- cohort to it would fail on staleness and read as a spend error. The ledger
-- itself is the primary source and cannot be stale relative to itself.
--
-- Points are integers, so this one is an exact equality rather than a tolerance.
-- The coalesce on the LEFT is tolerance, not normalisation: the mart deliberately
-- publishes NULL for a member with no point events (t_b3f95161 -- the pre-fix
-- contract, preserved), and every member in this join HAS point events by
-- construction, so the join itself already excludes the NULL case. If the mart
-- ever stops reading NULL for a member who does have events, that shows up as a
-- real mismatch rather than being silently absorbed by the coalesce.
select
    'lifetime_points_vs_ledger'     as check_name,
    c.member_id,
    c.lifetime_points_earned        as cohort_value,
    p.points_earned                 as control_value,
    c.lifetime_points_earned - p.points_earned as difference
from {{ ref('mart_loyalty_cohort') }} c
join (
    select
        member_id,
        sum(points_earned) as points_earned
    from {{ ref('stg_pos_loyalty_point_transactions') }}
    group by member_id
) p
  on p.member_id = c.member_id
where coalesce(c.lifetime_points_earned, 0) <> coalesce(p.points_earned, 0)

union all

-- .tier_upgrades_bound  the fan-out also inflated tier_upgrades 31.8x (45,779
-- against 1,441). A count of tier_change events can never exceed the number of
-- events it counts, so this is a BOUND rather than a reconciliation to a second
-- mart: it holds whatever the ledger says, needs no control relation, and would
-- have caught this too (403 members exceeded their own event count, by up to 97).
select
    'tier_upgrades_exceeds_events'  as check_name,
    c.member_id,
    c.tier_upgrades                 as cohort_value,
    e.events                        as control_value,
    c.tier_upgrades - e.events      as difference
from {{ ref('mart_loyalty_cohort') }} c
join (
    select
        member_id,
        count(*) as events
    from {{ ref('stg_pos_loyalty_point_transactions') }}
    group by member_id
) e
  on e.member_id = c.member_id
where coalesce(c.tier_upgrades, 0) > e.events

union all

-- .null_vs_zero_contract  THE ARM THAT COST A BRANCH ITS MERGE (t_b3f95161)
--
-- Two cards fixed this same defect independently (t_fd20999f on d7fe953,
-- t_ee251a69 on 20a1a0a) and each pre-aggregated the same two branches to member
-- grain. They disagreed about the NULL contract, and neither card's own
-- description matched the deployed table. Measured on CT107 BEFORE any fix:
--
--   column                   no-transaction members   verdict
--   total_spend                       4,362 NULL      NULL
--   total_transactions                4,362 zero     0
--   lifetime_points_earned            4,362 NULL      NULL   <-- not 0
--   tier_upgrades                     4,362 zero     0
--
-- The published contract is therefore ASYMMETRIC: the two columns that are
-- built from a COUNT read 0, and the two built from a SUM read NULL. Both
-- cards coalesced the SUM-on-NULL column to 0, which would have flipped 4,362
-- published values from NULL to 0 as a side effect of fixing a fan-out --
-- a second semantic change, to a second column, hidden inside a bug fix.
--
-- Why the asymmetry is CORRECT and not an accident: sum() over no rows is NULL
-- and count() over no rows is 0, so the pre-fix model reported exactly what the
-- aggregates produce. Preserving it means this fix changes the fan-out and
-- nothing else.
--
-- Why it is worth a permanent arm: the contract is invisible to every other test
-- in the project, and it is not cosmetic. `avg_lifetime_spend` in the model's own
-- tier_summary is computed as avg(total_spend), which IGNORES nulls -- so filling
-- them with 0 changes that published column from 81.51 to 0.43 on the bronze tier,
-- a 190x move, in a column no reconciliation test reads. A future "tidy up the
-- nulls" commit is exactly the shape of change that would slip through, so the
-- contract is pinned here rather than left to review.
--
-- Each arm states the EXPECTED shape, so a breach names the column and the
-- direction rather than just failing a count.
select
    'contract_total_transactions_zero_not_null' as check_name,
    c.member_id,
    c.total_transactions                     as cohort_value,
    0                                         as control_value,
    c.total_transactions                     as difference
from {{ ref('mart_loyalty_cohort') }} c
where c.total_transactions is null

union all

select
    'contract_tier_upgrades_zero_not_null',
    c.member_id,
    c.tier_upgrades,
    0,
    c.tier_upgrades
from {{ ref('mart_loyalty_cohort') }} c
where c.tier_upgrades is null

union all

-- lifetime_points_earned must read NULL for a member with NO point events. The
-- LEFT JOIN is what makes this checkable: a member who has events always has
-- their points summed, so a non-NULL value where the ledger has nothing at all
-- can only come from a coalesce. This is the arm that fails if the other branch's
-- coalesce is ever merged -- verified against the coalesced variant it returns
-- 4,362 rows, and against this model 0.
--
-- Note the direction: this asserts NULL where the ledger is EMPTY. The first
-- version of this arm asserted the opposite (0 for a member who HAS events) and
-- returned 0 rows against both models -- dead code that would have pinned
-- nothing. It is the no-events case that distinguishes the two contracts.
select
    'contract_lifetime_points_null_when_no_events',
    c.member_id,
    c.lifetime_points_earned,
    NULL::numeric,
    coalesce(c.lifetime_points_earned, 0)
from {{ ref('mart_loyalty_cohort') }} c
left join (
    select member_id, count(*) as events
    from {{ ref('stg_pos_loyalty_point_transactions') }}
    group by member_id
) e on e.member_id = c.member_id
where coalesce(e.events, 0) = 0
  and c.lifetime_points_earned is not null