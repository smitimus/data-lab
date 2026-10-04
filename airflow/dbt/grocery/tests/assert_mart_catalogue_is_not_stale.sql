{{ config(severity='error', tags=['post_marts']) }}

-- assert_mart_catalogue_is_not_stale
--
-- WHY THIS EXISTS INSTEAD OF JUST WIDENING THE ROW-COUNT BANDS
-- -------------------------------------------------------------
-- This is `assert_intermediate_layer_is_not_stale.sql` extended one layer up,
-- and it exists for the same reason that test does: a layer that was never
-- rebuilt produces the SAME ROW COUNT as a correctly built one, so every
-- row-count band in marts.yml goes green on it.
--
-- Measured on CT107 2026-10-04 (t_51d9bdb0). `raw_pos.products` was truncated
-- and reloaded by t_2f682d25, which rebuilt STAGING. The marts were never
-- rebuilt. Five of the six product marts carried the PREVIOUS generation's
-- catalogue — 0 of their 495 product ids resolved to the current 495:
--
--   mart_inventory_summary         ids=495  resolve=0   => STALE
--   mart_inventory_turnover        ids=495  resolve=0   => STALE
--   mart_product_performance       ids=495  resolve=0   => STALE
--   mart_product_price_elasticity  ids=495  resolve=0   => STALE
--   mart_promotion_effectiveness   ids=495  resolve=495 => current
--   mart_shrink_analysis           ids=225  resolve=0   => STALE
--
-- and the bands still passed. mart_product_performance held 64,362 rows with a
-- sane per-product spread; `expect_table_row_count_to_be_between` could not
-- tell that build from a correct one, because it was the same build, one
-- generation old. Widening a band to fit 64,362 would have made this test green
-- on data that is 100% orphaned.
--
-- It was ALSO not caught by anything else. On that slot, `dbt source freshness`
-- recorded `status='pass'` for raw_pos.products on all 14 runs
-- (2026-10-04 00:36 to 08:02, ops.source_freshness_history) — the source WAS
-- fresh, which is exactly the problem: the mart is a generation behind a source
-- that is perfectly healthy. Source freshness cannot see this. See
-- docs/mart-generation-mismatch.md.
--
-- WHAT IS ASSERTED, AND WHY THE ORPHAN SIDE IS THE ONE THAT MATTERS
-- ------------------------------------------------------------------
-- For each product-keyed mart, EVERY product_id in the mart must exist in the
-- staging source that DRIVES that mart. That is the root-cause direction: a row
-- whose grain key has no surviving parent is a row from a generation that no
-- longer exists.
--
-- The driver is per-mart and stated in the table below rather than taken from
-- the product catalogue, because "does this id resolve to a product" is the
-- wrong question for several of these marts. Two of them are driven by an
-- INVENTORY or SHRINKAGE feed, not by sales:
--   * mart_inventory_summary / mart_inventory_turnover are driven by
--     stg_inv_stock_levels, and mart_shrink_analysis by stg_inv_shrinkage_events
--     — 225 products today, not 495. Asserting them against
--     stg_pos_products would be asserting a number that has nothing to do with
--     the model.
--   * mart_inventory_turnover INNER-joins locations filtered to
--     location_type='store' (3 of 4 locations), so its expected set is the
--     stock rows at STORE locations.
-- A mart's driver is the relation its own FROM/WHERE names, EXCEPT where that
-- relation is itself downstream and can be stale in the same incident — see
-- the panel note below. Asserting against anything else would let a mart drift
-- away from its source and still pass.
--
-- WHICH RELATION IS THE DRIVER — AND WHY ONE OF THEM IS NOT THE PANEL
-- --------------------------------------------------------------------
-- The driver must be a relation that is CURRENT when the mart is current, and
-- STALE when the mart is stale. A driver that is itself downstream of the
-- mart's own inputs cannot do that job, because the two can be stale together.
--
-- mart_product_price_elasticity is the case that proves it, and the first
-- version of this test got it wrong. Its obvious driver is
-- `int_price_elasticity_panel`, the relation it actually reads — and that
-- driver is BLIND to this exact defect. Measured on the isolated reproduction:
--
--   orphans vs int_price_elasticity_panel  =     0    <- test says fine
--   orphans vs stg_pos_products            =   140    <- the defect
--
-- Because in this incident the INTERMEDIATE layer was stale as well —
-- assert_intermediate_layer_is_not_stale measured 384,440 of 384,440 orphans
-- one layer up — a mart and its intermediate driver were stale together, and
-- agreed with each other perfectly. The mart was absent from that RED run:
-- 5 marts and 10 breach rows, not 6 and 12. A test that goes quiet when the
-- defect it exists for is present is worse than no test, because it is trusted.
--
-- So its driver is `stg_pos_products` instead: the one product key space every
-- layer resolves to. Anchoring on the staging layer is what makes the check
-- cumulative down the stack rather than pairwise — a stale mart and a stale
-- intermediate still disagree with staging, because staging is a VIEW over the
-- raw table and was rebuilt with it.
--
-- This is safe to do for this mart specifically, and the reason is in its own
-- model: it INNER-joins the panel (`from coefficients c left join products p`),
-- so its product set is the panel's, and the panel is built from
-- stg_pos_transaction_items, whose ids all resolve to stg_pos_products.
--
-- ----------------------------------------------
-- THE UNCOVERED CHECK, AND WHY IT IS NOT "ALSO ZERO"
-- ----------------------------------------------
-- Orphan (mart row -> no parent) is the staleness direction, and it is
-- asserted at zero. Uncovered (parent -> no mart row) is also checked, because
-- it catches the OTHER half — a mart that silently lost a product — but it is
-- NOT asserted at zero. It is asserted EQUAL to the driver count, i.e. at the
-- level the mart's own join semantics produce. These differ legitimately:
-- mart_product_performance INNER-joins stg_pos_transactions, so 27 of 422,963
-- staging item rows have no parent transaction and are correctly absent. An
-- uncovered check pinned to the raw staging count would bake that ingest gap in
-- as correct and stop noticing a real one.
--
-- The exact expectation per mart, and what each one is derived from:
--
--  mart                        driver of its rows            uncovered ==
--  --------------------------  ----------------------------  ------------------
--  mart_product_performance    items INNER-JOINED to txns    those same items
--  mart_promotion_effectiveness items INNER-JOINED to txns    those same items
--  mart_product_price_elasticity stg_pos_products           catalogue products
--  mart_inventory_summary      stock_levels (all locations)  stock products
--  mart_inventory_turnover     stock_levels at STORE locs    stock products
--  mart_shrink_analysis        shrinkage_events              event products
--
-- Each uncovered expectation is a DISTINCT PRODUCT count, not a row count: two
-- marts in this list are not one row per product (mart_product_performance is
-- per product/location/day, 39,009 rows over 495 products), and pinning a row
-- count there would assert a grain the model does not claim.
--
-- A passing test returns 0 rows.

-- Every pair below is read by name, so the driver cannot drift away from the
-- mart without this file changing. `mart` / `driver` are the literal strings
-- used in the failure output an operator reads.
with mart_drivers as (

    -- [mart, its driving source, the key the two are matched on]
    select 'mart_product_performance'         as mart,
           'stg_pos_transaction_items JOIN stg_pos_transactions' as driver,
           'transaction_id'                   as driver_key
    union all
    select 'mart_promotion_effectiveness',
           'stg_pos_transaction_items JOIN stg_pos_transactions',
           'transaction_id'
    union all
    -- NOT int_price_elasticity_panel, which this mart actually reads: a driver
    -- that can be stale in the SAME incident is blind to the defect. See the
    -- header — this was measured, not assumed.
    select 'mart_product_price_elasticity',
           'stg_pos_products',
           'product_id'
    union all
    select 'mart_inventory_summary',
           'stg_inv_stock_levels',
           'product_id'
    union all
    -- store locations only: mart_inventory_turnover.sql INNER-joins
    -- `locations` filtered `where location_type = 'store'`.
    select 'mart_inventory_turnover',
           'stg_inv_stock_levels at store locations',
           'product_id'
    union all
    select 'mart_shrink_analysis',
           'stg_inv_shrinkage_events',
           'product_id'

),

-- The distinct product sets, one row per (mart, product_id). Written out per
-- mart rather than joined through mart_drivers because dbt needs a literal
-- `{{ "ref" }}()` per relation — a ref cannot be built from a string in a CTE.
mart_products as (

    select 'mart_product_performance' as mart, product_id
    from (select distinct product_id from {{ ref('mart_product_performance') }}) a

    union all
    select 'mart_promotion_effectiveness', product_id
    from (select distinct product_id from {{ ref('mart_promotion_effectiveness') }}) b

    union all
    select 'mart_product_price_elasticity', product_id
    from (select distinct product_id from {{ ref('mart_product_price_elasticity') }}) c

    union all
    select 'mart_inventory_summary', product_id
    from (select distinct product_id from {{ ref('mart_inventory_summary') }}) d

    union all
    select 'mart_inventory_turnover', product_id
    from (select distinct product_id from {{ ref('mart_inventory_turnover') }}) e

    union all
    select 'mart_shrink_analysis', product_id
    from (select distinct product_id from {{ ref('mart_shrink_analysis') }}) f

),

driver_products as (

    -- INNER-joined, matching mart_product_performance.sql /
    -- mart_promotion_effectiveness.sql, which join items to transactions.
    select 'mart_product_performance' as mart, product_id
    from (select distinct i.product_id
          from {{ ref('stg_pos_transaction_items') }} i
          join {{ ref('stg_pos_transactions') }} t
            on t.transaction_id = i.transaction_id) g

    union all
    select 'mart_promotion_effectiveness', product_id
    from (select distinct i.product_id
          from {{ ref('stg_pos_transaction_items') }} i
          join {{ ref('stg_pos_transactions') }} t
            on t.transaction_id = i.transaction_id) h

    union all
    -- stg_pos_products, not int_price_elasticity_panel. The panel is downstream
    -- of the mart's own inputs and can be stale in the same incident, at which
    -- point mart and panel agree with each other and the check reads 0. Staging
    -- is a view over the raw table and is rebuilt with it, so it is the layer
    -- that still disagrees.
    select 'mart_product_price_elasticity', product_id
    from (select distinct product_id from {{ ref('stg_pos_products') }}) i2

    union all
    select 'mart_inventory_summary', product_id
    from (select distinct product_id from {{ ref('stg_inv_stock_levels') }}) j

    union all
    select 'mart_inventory_turnover', product_id
    from (select distinct s.product_id
          from {{ ref('stg_inv_stock_levels') }} s
          where exists (select 1
                        from {{ ref('stg_locations') }} l
                        where l.location_id = s.location_id
                          and l.location_type = 'store')) k

    union all
    select 'mart_shrink_analysis', product_id
    from (select distinct product_id from {{ ref('stg_inv_shrinkage_events') }}) l2

),

orphan_counts as (

    -- THE DEFECT. A mart row whose product_id has no surviving parent in the
    -- mart's own driver: a row from a generation that no longer exists.
    select mp.mart                                  as check_name,
           'orphan_product_ids'                     as direction,
           count(*)::bigint                         as actual,
           0::bigint                                as expected
    from mart_products mp
    left join driver_products dp
      on dp.mart = mp.mart
     and dp.product_id = mp.product_id
    where dp.product_id is null
    group by mp.mart

    union all

    -- The other half. Asserted at the driver's OWN product count, which is what
    -- each mart's join semantics produce — not at a fixed number, and not at the
    -- raw staging row count (see the header on the INNER joins).
    select dp.mart,
           'uncovered_driver_product_ids',
           (select count(*)::bigint from driver_products x where x.mart = dp.mart)
               - count(distinct mp.product_id)::bigint,
           0::bigint
    from driver_products dp
    left join mart_products mp
      on mp.mart = dp.mart
     and mp.product_id = dp.product_id
    group by dp.mart

),

breaches as (

    select check_name, direction, actual, expected
    from orphan_counts
    where actual <> expected

)

select md.mart                                       as mart,
       md.driver                                     as driving_source,
       b.direction                                   as direction,
       b.actual                                      as actual,
       b.expected                                    as expected,
       b.actual - b.expected                         as difference
from breaches b
join mart_drivers md
  on md.mart = b.check_name
order by md.mart, b.direction
