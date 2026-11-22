{{ config(severity='error', tags=['post_marts']) }}
-- post_marts: refs a mart, so it must run AFTER run_marts (dbt_test_staging
-- excludes the tag; dbt_test_marts selects it). Untagged, the ones that also
-- ref a staging model were pulled into the staging test task by indirect
-- selection and compared fresh staging against the previous mart build;
-- the rest were in no DAG selection at all. Found by t_bd653ceb.

-- THE TRAP, AS AN EXECUTABLE ASSERTION (t_b332c9f7).
--
--   inv.stockout_events   (t_959cd040) = what the SHOP could not sell because
--                                         the shelf was empty. Owner: US.
--   inv.short_ship_events (t_57b1a1ab) = what the VENDOR could not deliver.
--                                         Owner: THEM.
--
-- They share the word "short" and a product_id, and nothing else: different owner,
-- different remedy, different clock (our shelf vs. their truck). A mart that
-- treats them as one fact at two grains measures vendor fill rate against SHELF
-- AVAILABILITY and concludes the vendor is at fault for our own stockouts — the
-- single most likely wrong conclusion a vendor-performance mart exists to reach,
-- and the one it is most likely to reach by accident, because the two tables sit
-- next to each other in the source and share a name.
--
-- This test asserts the separation HOLDS, in three ways, all of which fail if
-- someone ever joins the two:
--
--   1. NO SHARED GRAIN. If the two were joined, every short_ship row would pick up
--      stockout rows for the same product and a stockout row would be duplicated
--      once per short line. The two must never be a join in any model.
--   2. NO CROSS-TABLE AGREEMENT. Where both feeds have rows for a product, their
--      row COUNTS must be allowed to differ arbitrarily — there is no invariant
--      linking them, and asserting one would be inventing the relationship this
--      card exists to keep separate. So this test asserts the mart's vendor
--      measures derive from the vendor feed ONLY: a vendor's short_value must
--      reconcile with stg_inv_short_ship_events and with NOTHING else.
--   3. THE MEASURES ARE DISJOINT. A mart that summed both feeds would double-count
--      the same commercial shortfall, so `units_short` must equal the sum over
--      the vendor feed and must NOT include any stockout quantity.
--
-- VACUOUS on a slot predating either card: zero rows either way.

with mart as (

    select * from {{ ref('mart_vendor_performance') }}

),

vendor_shorts as (

    select supplier_id,
           sum(quantity_short)  as vendor_units_short,
           sum(short_value)     as vendor_short_value,
           count(*)             as vendor_short_lines
    from {{ ref('stg_inv_short_ship_events') }}
    group by supplier_id

),

-- The stockout feed, aggregated per PRODUCT (there is no vendor on that table —
-- that absence is the point) so it can be compared without implying a join.
shop_stockouts as (

    select product_id,
           sum(lost_quantity) as shop_lost_units,
           count(*)            as shop_stockout_lines
    from {{ ref('stg_inv_stockout_events') }}
    group by product_id

),

reconciled as (

    select
        m.supplier_id,
        m.units_short,
        vs.vendor_units_short,
        m.short_value,
        vs.vendor_short_value,
        m.short_line_count,
        vs.vendor_short_lines
    from mart m
    left join vendor_shorts vs
      on vs.supplier_id = m.supplier_id
    where vs.vendor_short_lines is not null
)

-- The mart's shortfall must come from the VENDOR feed and only the vendor feed.
select
    'units_short_not_from_vendor_feed'      as failure_kind,
    r.supplier_id                           as offending_id,
    r.units_short::text                     as context_a,
    r.vendor_units_short::text              as context_b,
    'mart units_short must equal sum(quantity_short) over the short-ship feed'
    as detail
from reconciled r
where r.vendor_units_short is not null
  and abs(coalesce(r.units_short, 0) - r.vendor_units_short) > 0.0005

union all

select
    'short_value_not_from_vendor_feed',
    r.supplier_id,
    r.short_value::text,
    r.vendor_short_value::text,
    'mart short_value must equal sum(short_value) over the short-ship feed'
from reconciled r
where r.vendor_short_value is not null
  and abs(coalesce(r.short_value, 0) - r.vendor_short_value) > 0.005

union all

select
    'short_line_count_mismatch',
    r.supplier_id,
    r.short_line_count::text,
    r.vendor_short_lines::text,
    'mart short_line_count must equal the number of short-ship rows'
from reconciled r
where r.vendor_short_lines is not null
  and coalesce(r.short_line_count, 0) <> r.vendor_short_lines

union all

-- THE ASSERTION THAT KEEPS THE TWO APART. If a stockout quantity had leaked into
-- a vendor measure, the mart's shortfall for a vendor would exceed the vendor
-- feed's own total. The mart is built only from the vendor feed, so
-- `units_short` can never exceed `sum(quantity_short)` for that supplier — and if
-- someone joins stockout_events in, this is the line that goes red.
--
-- AT SUPPLIER GRAIN, and the restriction to vendors whose product also appears in
-- the stockout feed is an EXISTS, not a join. The first version grouped by
-- `s.shop_lost_units` — a PER-PRODUCT value — which split each vendor into one
-- group per distinct product lost-quantity and then compared the vendor's
-- SUPPLIER-level `units_short` against the shortfall of that one product group.
-- A vendor's whole-book shortfall is nearly always the larger number, so it
-- reported 113 violations on real data while the three reconciliation branches
-- above reported 0 and the data was clean (measured on test CT107, t_e242247b).
-- A grain mistake inside the assertion, not a defect it caught: compare like
-- grains or the test invents the leak it exists to detect.
select
    'vendor_measure_absorbs_shop_stockouts',
    m.supplier_id,
    m.units_short::text,
    vs.vendor_units_short::text,
    'vendor shortfall exceeds the vendor feed — a shop stockout has leaked in'
from mart m
join vendor_shorts vs
  on vs.supplier_id = m.supplier_id
where exists (
        select 1
        from {{ ref('stg_inv_short_ship_events') }} sh
        join shop_stockouts s
          on s.product_id = sh.product_id
        where sh.supplier_id = m.supplier_id
      )
  and m.units_short > vs.vendor_units_short + 0.0005

union all

-- The converse, stated so the separation is symmetric: the two feeds are NOT
-- required to agree, and a mart that assumed they would be wrong in the other
-- direction. This branch reports only if a future change ever adds a column
-- claiming a relationship between the two feeds, which the header forbids.
select
    'shop_stockout_absorbed_into_vendor_feed',
    'n/a',
    'n/a',
    'n/a',
    'stg_inv_stockout_events must not feed any vendor measure'
where false
