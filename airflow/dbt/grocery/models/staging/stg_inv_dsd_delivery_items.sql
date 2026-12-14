-- DSD line items: one row per line of a DSD drop (verisim t_57b1a1ab).
-- Grain: one row per dsd_item_id. The source carries
-- UNIQUE (dsd_delivery_id, product_id), so a delivery has at most one line per
-- product.
--
-- `quantity_delivered = 0` is LEGAL AT THE SCHEMA LEVEL, but a fully missed line
-- leaves NO ROW here. The source column is CHECK (quantity_delivered >= 0), so a
-- zero line is representable and a `not_null` test is right while a "greater than
-- zero" test would be wrong — but the generator only writes an item row when
-- picked_qty > 0 (verisim suppliers.py:1349-1354), so a line the vendor delivered
-- nothing on is not in this table at all (measured pr-1/140 2026-12-14: 0 zeros in
-- 3,442 rows, minimum 1.0). Its record is a short_ship_event with
-- quantity_picked = 0 and detected_source = 'dsd_delivery'. Do NOT count missed
-- drops from `quantity_delivered = 0` here — that predicate can only ever read 0
-- (t_09243da9). Read stg_inv_short_ship_events for that event.
--
-- The unit cost is the vendor's invoice cost, so `line_total` is what we were
-- billed for what arrived; a delivery whose items sum to less than its
-- `total_units` is a vendor under-delivering against its own paperwork, which is
-- what assert_dsd_delivery_reconciles_with_items.sql (SEMA-24) catches at the
-- delivery grain.
--
-- THE INBOUND-SHORTAGE DISTINCTION, restated because this table sits next to two
-- other shortfall feeds and all three are easy to conflate:
--   * stg_inv_short_ship_events = a VENDOR could not deliver a full line (their
--                                truck/load), including a fully missed DSD line
--                                (quantity_picked = 0).
--   * this table              = what a DSD line ARRIVED with (their truck, at the
--                                shelf); a fully missed line writes no row here.
--   * stg_inv_stockout_events  = the SHOP could not sell (our shelf, empty).
-- A partially short DSD line produces BOTH an item row with quantity_delivered > 0
-- AND a short_ship_event with detected_source = 'dsd_delivery'; a fully missed line
-- produces ONLY the short_ship_event (quantity_picked = 0). Those are the same
-- commercial event at two grains — which is exactly why they must not be summed
-- together as if they were independent losses. `mart_vendor_performance.sql` reads
-- short_ship_events for the fill rate and the missed-drop counts, and this table
-- for delivered units/value, and never adds across them.
--
-- `supplier_id` / `location_id` / `delivery_date` are NOT columns of
-- inv.dsd_delivery_items: the route reaches them by joining inv.dsd_deliveries.
-- They are denormalised onto the line here so a consumer can aggregate lines
-- without a second join, and assert_dsd_delivery_items_parent_matches.sql proves
-- the denormalised copy agrees with the parent row rather than trusting it.
--
-- DEGRADES TO AN EMPTY SET ON A SLOT WHOSE SOURCE PREDATES t_57b1a1ab — see the
-- header of stg_inv_suppliers.sql for the full argument (HTTP 404 on dev 106 and
-- test 107, measured 2026-10-04). Empty means the slot's source predates the
-- card, NOT "no DSD delivery was ever short".

{% set relation_exists = raw_relation_exists('raw_inv', 'dsd_delivery_items', 'dsd_item_id') %}

with source as (

    {% if relation_exists %}

    select * from {{ source('raw_inv', 'dsd_delivery_items') }}

    {% else %}

    select null::text   as dsd_item_id,
           null::text   as dsd_delivery_id,
           null::text   as supplier_id,
           null::text   as supplier_name,
           null::text   as location_id,
           null::text   as location_name,
           null::date   as delivery_date,
           null::text   as product_id,
           null::text   as product_name,
           null::text   as category,
           null::numeric as quantity_delivered,
           null::numeric as unit_cost,
           null::numeric as line_total,
           null::text   as _sdc_extracted_at
    where 1 = 0

    {% endif %}

),

-- ids stay TEXT, as in every other inv staging model: the raw landzone holds TEXT
-- because grocery_ingest_api._ensure_table builds each raw table from the API JSON
-- payload.
--
-- `supplier_name` / `location_name` / `product_name` / `category` / `delivery_date`
-- are display copies joined in by the route, not columns of
-- inv.dsd_delivery_items.
renamed as (
    select
        dsd_item_id,
        dsd_delivery_id,
        product_id,
        -- Denormalised from the parent delivery by the route's join — see the
        -- note above; the parent-agreement test owns their correctness.
        supplier_id,
        location_id,
        -- ::date, because the degraded branch declares null::date and the raw
        -- landzone holds TEXT. Left bare, the two branches would publish different
        -- types for the same column, and a test comparing it to a date would fail
        -- only on the branch nobody had run.
        delivery_date::date,
        supplier_name,
        location_name,
        product_name,
        category,
        -- NOT NULL, and the schema allows ZERO — but the generator writes no row
        -- for a fully missed line (see the header), so a zero is not produced.
        quantity_delivered::numeric(8,3)           as quantity_delivered,
        unit_cost::numeric(10,4)                   as unit_cost,
        line_total::numeric(12,2)                  as line_total,
        -- The flag that makes a zero row legible IF the source ever writes one,
        -- rather than left for every consumer to re-derive from
        -- `quantity_delivered = 0`, because the distinction it protects (a
        -- zero-quantity row vs. an unpopulated column) is exactly the one a
        -- `coalesce(quantity_delivered, 0)` would erase. A fully missed line is
        -- NOT expressed here — the generator writes no item row for it (see the
        -- header) — so this is false on every row measured so far; it is kept
        -- for a source that records a zero line.
        --
        -- ::numeric IS ON THE OPERAND, not implied by the alias above. Postgres
        -- does not expose a SELECT-list alias to a SIBLING expression, so a bare
        -- `quantity_delivered` here resolves to the raw TEXT column and the
        -- comparison becomes text = integer. That compiled only on the degraded
        -- branch, where the source column is already numeric (t_e242247b).
        (quantity_delivered::numeric = 0)          as is_missed_drop,
        -- line_total should be quantity * unit_cost. The source computes it, so
        -- this is a mirror and the invariant belongs in a test — but the gap is
        -- carried so a mart can price the shortfall without re-doing it.
        round(quantity_delivered::numeric * unit_cost::numeric, 2)
                                                    as recomputed_line_total,
        round(line_total::numeric
              - round(quantity_delivered::numeric * unit_cost::numeric, 2), 2)
                                                    as line_total_gap,
        _sdc_extracted_at                          as _extracted_at,
        -- Which branch produced this row. NOT business data; nothing filters on
        -- it. See stg_inv_short_ship_events for why it is here.
        {{ 'true' if relation_exists else 'false' }} as source_relation_available,
        {{ "'inv.dsd_delivery_items'" if relation_exists else "'absent'" }}
                                                     as _extract_source
    from source
)

select * from renamed
