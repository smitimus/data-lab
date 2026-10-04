{{ config(severity='error', tags=['post_marts']) }}

-- assert_intermediate_layer_is_not_stale
--
-- WHY THIS EXISTS INSTEAD OF JUST WIDENING THE ROW-COUNT BANDS
-- marts.yml carries row-count bands on int_shrinkage_attributed (1-300,000)
-- and int_pos_sales_enriched (1,000-5,000,000), and both were reported as
-- "stale bands sized for a smaller dataset" on a 43-day window. They are NOT
-- stale. Measured on CT107 2026-10-04, those bands are correct for correctly
-- built data:
--
--   int_shrinkage_attributed   =  11,961 rows  -> inside 1-300,000
--   int_pos_sales_enriched      = 422,936 rows  -> inside 1,000-5,000,000
--
-- What was actually true is that the intermediate layer had NOT been rebuilt.
-- Every int_ model's rows had ZERO overlap with its own staging source:
-- 384,440 of 384,440 int_shrinkage_attributed event_ids and 6,618,370 of
-- 6,618,370 int_pos_sales_enriched item_ids were absent from the staging rows
-- they claim to derive from, left over from the pre-purge source generation
-- (t_2f682d25 truncated and reloaded CT107's raw layer; nothing downstream
-- was rebuilt). The band was reporting a stale LAYER, not a wide model.
--
-- Widening the band to fit 384,440 would have made this test green on data
-- that is 97% orphaned. So the band stays and this test names the real defect.
--
-- `post_marts` tag: refs intermediate + staging, and its sibling cross-layer
-- asserts ride dbt_test_marts (see grocery_dbt.py). A singular test has no
-- 'marts' path element in its FQN, so the tag is the only thing that puts it
-- in `dbt test --select marts tag:post_marts`.

-- CHECK 1 + 2 — the root-cause direction.
-- A row in an enrichment model whose grain key has no surviving upstream
-- parent is a row from a generation that no longer exists. It is the defect
-- itself, and it is invisible to a row-count band: the count is exactly what
-- an unfanned join would produce. Zero orphans is the real invariant.
--
-- CHECK 3 + 4 — the fan-out / drop direction.
-- Counts are compared against the rows that SURVIVE each model's own join
-- semantics, not against raw staging counts. This distinction is load-bearing:
--   * int_shrinkage_attributed LEFT-joins products and locations, so it must
--     keep EVERY staging row.
--   * int_pos_sales_enriched INNER-joins stg_pos_transactions
--     (int_pos_sales_enriched.sql:112), so items with no parent transaction
--     are legitimately dropped: 27 of 422,963 today. Asserting equality with
--     the raw staging count would bake that 27-row ingest gap in as correct
--     and stop noticing a real one. If that join is ever changed to a LEFT
--     join, this check is expected to fail and the expectation is updated
--     deliberately.
--
-- A passing test returns 0 rows.

with expected_counts as (

    select 'int_shrinkage_attributed.row_count' as check_name,
           (select count(*) from {{ ref('int_shrinkage_attributed') }}) as actual,
           -- all-LEFT-join: every staging shrinkage event survives
           (select count(*) from {{ ref('stg_inv_shrinkage_events') }}) as expected

    union all

    select 'int_pos_sales_enriched.row_count',
           (select count(*) from {{ ref('int_pos_sales_enriched') }}),
           -- INNER join to transactions: only items with a parent survive
           (select count(*)
            from {{ ref('stg_pos_transaction_items') }} i
            join {{ ref('stg_pos_transactions') }} t
              on t.transaction_id = i.transaction_id)

),

orphan_counts as (

    select 'int_shrinkage_attributed.orphan_rows' as check_name,
           count(*)::bigint as actual,
           0::bigint as expected
    from {{ ref('int_shrinkage_attributed') }} a
    left join {{ ref('stg_inv_shrinkage_events') }} s
      on s.event_id = a.event_id
    where s.event_id is null

    union all

    select 'int_pos_sales_enriched.orphan_rows',
           count(*)::bigint,
           0::bigint
    from {{ ref('int_pos_sales_enriched') }} a
    left join {{ ref('stg_pos_transaction_items') }} s
      on s.item_id = a.item_id
    where s.item_id is null

),

breaches as (

    select check_name, actual, expected
    from expected_counts
    where actual <> expected

    union all

    select check_name, actual, expected
    from orphan_counts
    where actual <> expected

)

select check_name,
       actual,
       expected,
       actual - expected as difference
from breaches
order by check_name