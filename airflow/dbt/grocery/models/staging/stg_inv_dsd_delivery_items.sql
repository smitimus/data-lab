-- DSD line items: one row per line of a DSD drop (verisim t_57b1a1ab).
-- Grain: one row per dsd_item_id. The source carries
-- UNIQUE (dsd_delivery_id, product_id), so a delivery has at most one line per
-- product.
--
-- `quantity_delivered = 0` IS A MISSED DROP, NOT A MISSING ROW. This is the whole
-- point of the table: a line that arrives with nothing on it is the record that
-- makes the shortfall VISIBLE, which is why the source column is
-- CHECK (quantity_delivered >= 0) rather than (> 0). A `not_null` test on it
-- would be right and a "greater than zero" test would be wrong — do not "fix" this
-- column with a positivity expectation, and do not read a zero as missing data.
--
-- The unit cost is the vendor's invoice cost, so `line_total` is what we were
-- billed for what arrived; a delivery whose items sum to less than its
-- `total_units` is a vendor under-delivering against its own paperwork, which is
-- what assert_dsd_delivery_reconciles_with_items.sql (SEMA-24) catches at the
-- delivery grain.
--
-- THE INBOUND-SHORTAGE DISTINCTION, restated because this table sits next to two
-- other shortfall feeds and all three are easy to conflate:
--   * stg_inv_short_ship_events = a VENDOR could not deliver (their truck/load).
--   * this table              = a DSD line arrived EMPTY (their truck, at the
--                                shelf) — the delivery-grain expression of the
--                                same vendor failure.
--   * stg_inv_stockout_events  = the SHOP could not sell (our shelf, empty).
-- A DSD drop that lands with a zero line produces BOTH a dsd_delivery_item at 0
-- AND, where the source books it, a short_ship_event with detected_source =
-- 'dsd_delivery'. Those are the same commercial event at two grains — which is
-- exactly why they must not be summed together as if they were independent
-- losses. `mart_vendor_performance.sql` reads short_ship_events for the fill rate
-- and this table for delivery reliability, and never adds across them.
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
        -- NOT NULL but explicitly allowed to be ZERO: a zero is a missed drop.
        quantity_delivered::numeric(8,3)           as quantity_delivered,
        unit_cost::numeric(10,4)                   as unit_cost,
        line_total::numeric(12,2)                  as line_total,
        -- The flag that makes a zero legible. Stated as a boolean rather than left
        -- for every consumer to re-derive from `quantity_delivered = 0`, because
        -- the distinction it protects (a missed drop vs. an unpopulated column)
        -- is exactly the one a `coalesce(quantity_delivered, 0)` would erase.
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
