{{ config(severity='error', tags=['post_marts']) }}

-- assert_loyalty_marts_reconcile
--
-- WHY THIS EXISTS INSTEAD OF A ROW-COUNT BAND
-- marts.yml carried `expect_table_row_count_to_be_between` 1..100,000 on both
-- mart_loyalty_cohort and mart_loyalty_rfm, and the reported reason was
-- "ingest is at 68,576 of a 100,000 ceiling -- one growth cycle from failing"
-- (t_05fa0b73). That reason was a MEASUREMENT ARTEFACT, and the band was
-- measuring the wrong thing twice over:
--
--   1. Both models are one row per member_id over stg_pos_loyalty_members,
--      and their count is `count(*)` of that staging view by construction.
--      A ceiling on it does not guard the model -- it guards the size of the
--      source. It can only ever expire.
--   2. 68,576 was not today's member count. Measured in one psql session on
--      CT107 2026-10-04: stg_pos_loyalty_members = 5,499 while both marts
--      held 68,576, with ZERO shared member_ids -- every mart row was a
--      member of the pre-purge generation that t_2f682d25 removed. The 68,576
--      are the snapshot.snap_pos_loyalty_members generation. Real headroom was
--      18.2x, not 1.46x.
--
-- So the band was NOT near expiry, and it was NOT reporting growth. It was
-- silently passing over a mart layer that had not been rebuilt. Raising it
-- would have made that worse: the test would go green on 100% phantom
-- members. This test names the real invariant instead, and it is the same
-- shape as assert_intermediate_layer_is_not_stale (t_092c1d97), which is the
-- guard for the sibling stale layer.
--
-- WHY THE CHECKS ARE SPLIT THE WAY THEY ARE
-- `count == member_count` alone cannot tell a stale generation from a fan-out:
-- a member join that multiplied rows would satisfy a RATIO bound and fail
-- only an equality, and a stale layer is exactly a case where the equality is
-- the thing that is wrong. So all three directions are asserted separately:
--
--   .row_count        count(mart) == count(members). Both models LEFT-join
--                     from the member list and group by member_id, so neither
--                     can add or drop a member. This is EQUALITY, not a ratio.
--   .orphan_rows      a member_id in the mart with no surviving row in
--                     stg_pos_loyalty_members. This is the check that fires
--                     on a pre-purge generation, and it is the one that would
--                     have caught the 68,576-of-68,576 state above. It is
--                     reported SEPARATELY from the count so a reader is told
--                     which direction is wrong: a count mismatch with zero
--                     orphans means a fan-out, and orphans with a matching
--                     count means a stale generation.
--   .missing_members  the reverse: a member with no row in the mart. Both
--                     models drive off the member list with LEFT joins, so
--                     every member MUST appear -- a member silently absent is
--                     a dropped member, not a tolerated gap. (int_pos_sales_enriched
--                     legitimately drops 27 items and so cannot use equality;
--                     these two have no such edge.)
--
-- ZERO ROWS ON A HEALTHY LAYER, INCLUDING WHEN THE PROGRAMME IS EMPTY: the
-- checks are `<>`, not `<`, so a genuinely empty source (0 members, 0 mart
-- rows) passes. A band with min_value: 1 was the only thing here that could
-- even notice that case, and it noticed it as a failure.
--
-- `post_marts` tag: refs mart models, so this must run AFTER run_marts
-- (dbt_test_staging excludes the tag). Same contract as the sibling asserts.

with member_count as (
    select count(*)::bigint as members
    from {{ ref('stg_pos_loyalty_members') }}
),

count_checks as (

    select 'mart_loyalty_cohort.row_count'                      as check_name,
           (select count(*)::bigint from {{ ref('mart_loyalty_cohort') }}) as actual,
           (select members from member_count)                   as expected

    union all

    select 'mart_loyalty_rfm.row_count',
           (select count(*)::bigint from {{ ref('mart_loyalty_rfm') }}),
           (select members from member_count)

),

orphan_checks as (

    select 'mart_loyalty_cohort.orphan_rows'                    as check_name,
           count(*)::bigint                                      as actual,
           0::bigint                                            as expected
    from {{ ref('mart_loyalty_cohort') }} m
    left join {{ ref('stg_pos_loyalty_members') }} s
      on s.member_id = m.member_id
    where s.member_id is null

    union all

    select 'mart_loyalty_rfm.orphan_rows',
           count(*)::bigint,
           0::bigint
    from {{ ref('mart_loyalty_rfm') }} m
    left join {{ ref('stg_pos_loyalty_members') }} s
      on s.member_id = m.member_id
    where s.member_id is null

),

missing_checks as (

    select 'mart_loyalty_cohort.missing_members'                as check_name,
           count(*)::bigint                                      as actual,
           0::bigint                                            as expected
    from {{ ref('stg_pos_loyalty_members') }} s
    left join {{ ref('mart_loyalty_cohort') }} m
      on m.member_id = s.member_id
    where m.member_id is null

    union all

    select 'mart_loyalty_rfm.missing_members',
           count(*)::bigint,
           0::bigint
    from {{ ref('stg_pos_loyalty_members') }} s
    left join {{ ref('mart_loyalty_rfm') }} m
      on m.member_id = s.member_id
    where m.member_id is null

),

breaches as (

    select check_name, actual, expected from count_checks   where actual <> expected
    union all
    select check_name, actual, expected from orphan_checks  where actual <> expected
    union all
    select check_name, actual, expected from missing_checks where actual <> expected

)

select check_name,
       actual,
       expected,
       actual - expected as difference
from breaches
order by check_name