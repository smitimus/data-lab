-- SEMA-24: a DSD delivery's header totals reconcile with its own items.
--     total_units  == sum(items.quantity_delivered)
--     total_value  == sum(items.line_total)
--     line_count   == count(items)
--
-- The source does NOT constrain these — the generator computes the header from the
-- items, but nothing at the schema level forces it, so a mart reading the header
-- alone could be reporting a delivery's size off by any amount and no single-table
-- test would notice. This is the dbt-side mirror of the harness check.
--
-- WHY EACH PIECE MATTERS DIFFERENTLY:
--   * `line_count` is the cheapest and the most diagnostic. A header claiming five
--     lines with four items is a dropped or double-loaded item, and it is also the
--     one a paging bug in the ingest would produce — the loader pages
--     dsd-delivery-items by `delivery_date` and reconciles against the API's own
--     `total`, so a mismatch here means the two disagree about the row count.
--   * `total_units` catches a header that disagrees with its items. Note that a
--     zero-quantity line is schema-legal (CHECK >= 0) but the current generator
--     writes no item row for a fully missed line (0 of 3,442 measured, t_09243da9)
--     — the branches below still guard a source that does write one.
--   * `total_value` is compared at the source's own NUMERIC(14,2) scale with a
--     half-cent tolerance — the only difference a correct row can produce through
--     a numeric round trip. The items are NUMERIC(12,2) each and there can be
--     hundreds, so their sum is rounded at 2dp exactly; a cent-scale tolerance
--     would pass a header that is genuinely a cent wrong, and a dollar-scale one
--     would pass a header that is a dollar wrong.
--
-- A delivery with NO items at all is reported separately rather than folded into
-- the mismatch branch: `total_units = 0` reconciles with an empty sum perfectly
-- well, so the arithmetic would pass it while the delivery itself is an empty
-- truck — which `line_count = 0` states explicitly and is worth seeing.
--
-- VACUOUS on a slot predating t_57b1a1ab (both models degrade to zero rows).

with deliveries as (
    select * from {{ ref('stg_inv_dsd_deliveries') }}
),

items as (
    select * from {{ ref('stg_inv_dsd_delivery_items') }}
),

-- Roll the items up once, at the same grain as the delivery header.
rolled as (
    select
        d.dsd_delivery_id,
        d.supplier_id,
        d.location_id,
        d.delivery_date,
        d.total_units,
        d.total_value,
        d.line_count,
        count(i.dsd_item_id)          as item_count,
        coalesce(sum(i.quantity_delivered), 0) as item_units,
        coalesce(sum(i.line_total), 0)          as item_value,
        coalesce(sum(case when i.is_missed_drop then 1 else 0 end), 0)
                                     as missed_drop_lines
    from deliveries d
    left join items i
      on i.dsd_delivery_id = d.dsd_delivery_id
    group by d.dsd_delivery_id, d.supplier_id, d.location_id, d.delivery_date,
             d.total_units, d.total_value, d.line_count
)

select
    'line_count_mismatch'                     as failure_kind,
    r.dsd_delivery_id                         as offending_id,
    r.supplier_id                             as context_a,
    r.line_count::text                        as context_b,
    'header line_count ' || r.line_count
        || ' != ' || r.item_count || ' items'  as detail
from rolled r
where r.line_count <> r.item_count

union all

select
    'total_units_mismatch',
    r.dsd_delivery_id,
    r.supplier_id,
    r.total_units::text,
    'header total_units ' || r.total_units
        || ' != sum(items.quantity_delivered) ' || r.item_units
from rolled r
where abs(r.total_units - r.item_units) > 0.0005

union all

select
    'total_value_mismatch',
    r.dsd_delivery_id,
    r.supplier_id,
    r.total_value::text,
    'header total_value ' || r.total_value
        || ' != sum(items.line_total) ' || r.item_value
from rolled r
where abs(r.total_value - r.item_value) > 0.005

union all

-- The empty truck. Reconciles arithmetically, which is exactly why it needs its
-- own branch: a zero-line delivery is a real event (the vendor came and delivered
-- nothing, or the drop failed) and it would otherwise pass silently as a
-- consistent zero.
select
    'empty_delivery',
    r.dsd_delivery_id,
    r.supplier_id,
    r.delivery_date::text,
    'delivery carries no item rows (line_count = 0)'
from rolled r
where r.item_count = 0

union all

-- A delivery whose items all arrived empty. The reconciliation is satisfied here
-- too — the header correctly says zero units — so without this branch the one row
-- a procurement analyst most wants to see (the vendor arrived and delivered
-- nothing at all) would read as a consistent, healthy, zero-unit delivery.
select
    'all_lines_missed',
    r.dsd_delivery_id,
    r.supplier_id,
    r.delivery_date::text,
    'every line on this delivery has quantity_delivered = 0'
from rolled r
where r.item_count > 0
  and r.missed_drop_lines = r.item_count
