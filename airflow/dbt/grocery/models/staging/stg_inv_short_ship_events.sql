-- Inbound-shortage feed: one row per LINE a vendor could not fill
-- (verisim t_57b1a1ab). Grain: one row per short_ship_id.
--
-- ============================================================================
-- THE TRAP THIS TABLE EXISTS NEXT TO. DO NOT JOIN THIS TO stg_inv_stockout_events.
-- ============================================================================
--   * inv.stockout_events (t_959cd040) = what the SHOP could not sell because the
--     shelf was empty. Owner: us. Remedy: reorder, adjust safety stock.
--   * inv.short_ship_events (t_57b1a1ab) = what the VENDOR could not deliver.
--     Owner: them. Remedy: credit memo, renegotiate terms.
--
-- They share the word "short" and a `product_id`, and nothing else: different
-- owner, different remedy, different clock (our shelf vs. their truck). A mart
-- that treats them as one fact at two grains measures vendor fill rate against
-- SHELF AVAILABILITY and concludes the vendor is at fault for our own
-- stockouts — the single most likely wrong conclusion a vendor-performance mart
-- exists to reach. Verisim harness check SEMA-14 asserts the vendor blamed on a
-- short-ship is the one that supplies that PRODUCT, not the one that happened to
-- be on the load; a cross-grain join cannot even express that.
--
-- There is deliberately no join to stg_inv_stockout_events anywhere in this
-- model, and `mart_vendor_performance.sql` repeats this at the top of the file.
--
-- ============================================================================
-- WHAT THIS FEED ADDS THAT NOTHING BEFORE IT COULD.
-- ============================================================================
-- `transport.receive_delivered_loads` builds each receipt from
-- `WHERE fi.pick_status = 'picked'` — so a line the warehouse could NOT fill left
-- no trace anywhere. It was not written to the receipt, and it was not written to
-- a lost-sales table either, because it never became a sale. The vendor's failure
-- was invisible: the honest reading of a short pick used to be "it never
-- happened". Every row here is a shortfall somebody was told nothing about.
--
-- `quantity_requested - quantity_picked = quantity_short` is the source's own
-- CHECK, so the three columns are one fact in three places; the mart asserts the
-- relationship rather than trusting any single column.
--
-- PROMISE VS REALITY. `promised_lead_time_days` / `realized_lead_time_days` are
-- recorded PER EVENT because `inv.products.lead_time_days` was one static integer
-- per product: before this card the promise and the reality were the same number
-- by construction, so no on-time measurement was possible at all. The generator
-- draws the realised figure around `inv.suppliers.lead_time_mean_days`, so
-- `realized - promised` is a real signed measurement.
--
-- DEGRADES TO AN EMPTY SET ON A SLOT WHOSE SOURCE PREDATES t_57b1a1ab — see the
-- header of stg_inv_suppliers.sql for the full argument (HTTP 404 on dev 106 and
-- test 107, measured 2026-10-04; an unbuilt relation takes the whole staging
-- invocation down). Empty means the slot's source predates the card, NOT "no
-- vendor ever short-shipped": a mart dividing by an empty feed would publish a
-- 100% fill rate for every vendor, which is a perfect vendor book invented out
-- of an absent table.
--
-- `_extract_source` records WHICH branch produced the row. It is not business
-- data and nothing should filter on it; it exists so that a reviewer looking at a
-- populated mart on an unredeployed slot can tell "the source has these tables
-- and they are empty" from "the source has none of these tables" without opening
-- two files. `source_relation_available` is the boolean form of the same fact.

{% set relation_exists = raw_relation_exists('raw_inv', 'short_ship_events', 'short_ship_id') %}

with source as (

    {% if relation_exists %}

    select * from {{ source('raw_inv', 'short_ship_events') }}

    {% else %}

    select null::text   as short_ship_id,
           null::text   as fulfillment_item_id,
           null::text   as fulfillment_id,
           null::text   as supplier_id,
           null::text   as supplier_name,
           null::text   as product_id,
           null::text   as product_name,
           null::text   as category,
           null::text   as location_id,
           null::text   as location_name,
           null::text   as detected_source,
           null::numeric as quantity_requested,
           null::numeric as quantity_picked,
           null::numeric as quantity_short,
           null::numeric as unit_cost,
           null::numeric as short_value,
           null::integer as promised_lead_time_days,
           null::integer as realized_lead_time_days,
           null::boolean as is_creditable,
           null::timestamptz as event_dt,
           null::text   as scenario_tag,
           null::text   as created_at,
           null::text   as _sdc_extracted_at
    where 1 = 0

    {% endif %}

),

-- ids stay TEXT, as in every other inv staging model: the raw landzone holds TEXT
-- because grocery_ingest_api._ensure_table builds each raw table from the API JSON
-- payload.
--
-- `product_name` / `category` / `location_name` / `supplier_name` are display
-- copies joined in by the route, not columns of inv.short_ship_events. Carried so a
-- BI consumer does not have to join to render a row.
--
-- `created_at` IS served by this route (unlike suppliers and receipts), and it
-- is DEFAULT NOW() at the source — the INSERT clock, not the business clock.
-- `event_dt` is the business clock and it BACKDATES: a realtime tick writes it
-- at the simulated instant and a backfill hour writes it for the hour being
-- generated, so the source holds rows below today's watermark that arrive
-- after the previous run read past them. That is why inv_stockout_events needs
-- INCREMENTAL_LOOKBACK_DAYS to catch its late writes — its route does not
-- serve the insert clock. THIS route does, so it is watermarked on it and
-- needs no reach. Both columns are carried so a reader can tell "when the
-- shortfall happened" from "when we learned of it".
renamed as (
    select
        short_ship_id,
        supplier_id,
        product_id,
        location_id,
        fulfillment_id,
        fulfillment_item_id,
        -- Display copies from the route's joins (see above).
        supplier_name,
        product_name,
        category,
        location_name,
        -- 'receiving' = discovered at OUR receiving dock (warehouse vendor).
        -- 'dsd_delivery' = the vendor's own truck at the shelf (DSD vendor).
        -- Kept as a dimension, not normalised away: a DSD short is credited on
        -- the spot while a warehouse short waits for a dock claim, so the two
        -- have different claim windows and different aging.
        detected_source,
        -- NUMERIC(8,3) upstream and the generator rounds to 3dp at every step, so
        -- `requested - picked = short` is exact AT THAT SCALE. This model must not
        -- widen or narrow it: re-rounding here would make the reconciliation fail
        -- on rows that are correct at source, which is precisely the mistake
        -- documented on stg_inv_stockout_events' quantities.
        quantity_requested::numeric                as quantity_requested,
        quantity_picked::numeric                   as quantity_picked,
        quantity_short::numeric                    as quantity_short,
        unit_cost::numeric(10,4)                   as unit_cost,
        short_value::numeric(12,2)                 as short_value,
        promised_lead_time_days::int               as promised_lead_time_days,
        realized_lead_time_days::int               as realized_lead_time_days,
        -- Signed: negative means the vendor was FAST, positive means late. Carried
        -- as its own column rather than left to every consumer to subtract, so the
        -- sign convention is stated once.
        --
        -- BOTH OPERANDS ARE CAST because the aliases two lines up are SIBLINGS in
        -- this SELECT list and Postgres does not expose them to this expression:
        -- bare names resolve to the raw TEXT columns and the subtraction becomes
        -- text - text. That is the same trap as is_missed_drop on
        -- stg_inv_dsd_delivery_items, and it also only appeared on the branch where
        -- the source is really TEXT (t_e242247b).
        (realized_lead_time_days::int - promised_lead_time_days::int)
                                                      as lead_time_slippage_days,
        -- ::boolean, because the degraded branch declares null::boolean and the raw
        -- landzone holds TEXT. The cast is repeated in the CASE below for the same
        -- sibling-alias reason — `is_creditable` there does NOT see this alias.
        is_creditable::boolean                        as is_creditable,
        event_dt::timestamptz                      as event_dt,
        event_dt::date                             as event_date,
        scenario_tag,
        created_at::timestamptz                    as created_at,
        -- The source's own CHECK is
        --   quantity_short = quantity_requested - quantity_picked
        -- so this is a MIRROR OF THE CHECK'S ERROR — the GAP, not the shortfall.
        -- The invariant belongs in the singular test
        -- (assert_short_ship_quantities_balance.sql) rather than here. Recomputed
        -- here at 3dp — the scale the generator rounds at, so an exact-at-source
        -- row is exactly 0 and a real defect shows its full magnitude.
        --
        -- The subtraction below was the SHORTFALL (requested - picked) rather than
        -- the gap (short - (requested - picked)), contradicting this comment and
        -- the test that reads it: every correct row carried a non-zero "gap" and
        -- `abs(quantity_balance_gap) > 0.0005` went red on all 143 real rows the
        -- first time this model had any (t_e242247b). The degraded branch has no
        -- rows, so no earlier run could see it. Measured after the fix: 0 rows
        -- with a non-zero gap, while the independent reconciliation branch of the
        -- same test (quantity_short vs requested - picked) was already 0.
        round(quantity_short::numeric
              - (quantity_requested::numeric - quantity_picked::numeric), 3)
                                                      as quantity_balance_gap,
        -- The vendor's share vs ours. A creditable short is recoverable money; a
        -- non-creditable one is our cost. Splitting it here is what makes
        -- `recoverable_value` in the mart a real number.
        case
            when is_creditable::boolean then short_value::numeric(12,2)
            else 0::numeric(12,2)
        end                                         as recoverable_value,
        _sdc_extracted_at                          as _extracted_at,
        -- Which branch produced this row. NOT business data — nothing should
        -- filter on it. It answers "is this slot's source predating the card?"
        -- from inside the data, which is the question every comment above keeps
        -- having to answer by hand.
        {{ 'true' if relation_exists else 'false' }}  as source_relation_available,
        {{ "'inv.short_ship_events'" if relation_exists else "'absent'" }}
                                                      as _extract_source
    from source
)

select * from renamed
