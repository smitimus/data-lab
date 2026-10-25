-- Vendors are first-class (verisim t_57b1a1ab). Grain: one row per supplier.
--
-- WHY THIS TABLE IS THE POINT OF THE CARD. Before t_57b1a1ab the vendor was a
-- string: `inv.products.supplier_name` / `inv.receipts.supplier_name` held a
-- display name and nothing else, so the two questions a procurement analyst asks
-- — "how well does this vendor fill, relative to what it PROMISED" and "what are
-- its payment terms" — had no answer in the data at all. Worse, the short rate
-- was a flat 5% on every line of every order, so a fill rate computed over the
-- old receipt feed measured nothing about any individual vendor.
--
-- `lead_time_mean_days` is the PROMISE and `lead_time_stddev_days` is the spread
-- the generator draws around it, which is what makes
-- `stg_inv_short_ship_events.realized_lead_time_days` a measurement instead of
-- the same number restated. `short_ship_rate` is this vendor's own expected short
-- rate, so comparing two vendors' realised fill rates is comparing two
-- different commitments.
--
-- DEGRADES TO AN EMPTY SET ON A SLOT WHOSE SOURCE PREDATES t_57b1a1ab.
--
-- Measured 2026-10-04 on dev 106 AND test 107, both pinned to images predating
-- the card: `/grocery/inventory/suppliers` answers HTTP 404 `{"detail":"Not
-- Found"}` — the route is not registered at all, which is a stronger absence than
-- the `available: false` a guard would return, and it means there is no raw table
-- either. A staging model that `source()`s the relation unconditionally therefore
-- fails to PARSE, and `dbt run --select staging` is ONE invocation — so a single
-- unbuilt relation takes the entire staging layer down.
--
-- So the reference is chosen at compile time via `raw_relation_exists()`, exactly
-- as `stg_inv_stockout_events.sql` does for the t_959cd040 tables and as
-- macros/pos_elasticity_columns.sql does for a column the API stopped sending:
-- ask the database whether the relation exists, and emit a typed empty set when it
-- does not.
--
-- WHAT AN EMPTY SET MUST NOT BE READ AS. Empty means "this slot's source has
-- never been regenerated since t_57b1a1ab", NOT "no vendor ever short-shipped".
-- `schema.sql` only ever runs on an empty database, so a slot reaches the vendor
-- tables only via a wipe+reseed or a fresh deploy. A mart that divided by an empty
-- short-ship feed would report a 100% fill rate — a PERFECT vendor book — for
-- every vendor in the estate, which is the most confident wrong answer a vendor
-- mart can give. `mart_vendor_performance` is written to emit zero rows in that
-- situation rather than a row of zeroes and 100%.
--
-- Once a slot is redeployed onto a post-t_57b1a1ab image and reseeded, this model
-- needs no change: the probe finds the relation and the real branch compiles.
--
-- COLUMN NOTE, `product_count` / `short_ship_count`: these two are served by the
-- route as correlated scalar subqueries, so they are NOT columns of
-- `inv.suppliers`. They are a convenience count computed at the API, not part of
-- the table, and they are carried through as such — a mart that needs the real
-- per-supplier product count must count it (stg_inv_products is the truth), not
-- trust this route-level tally, which is capped by nothing here but would drift
-- from the EDW if the products route and the suppliers route were ever walked at
-- different times.

{% set relation_exists = raw_relation_exists('raw_inv', 'suppliers', 'supplier_id') %}

with source as (

    {% if relation_exists %}

    select * from {{ source('raw_inv', 'suppliers') }}

    {% else %}

    -- Typed empty set: every column the real branch selects, with the cast it
    -- would apply, so a downstream model or test referencing this one still
    -- compiles and type-checks on a slot with no vendor tables yet.
    -- `where 1 = 0` is a real predicate on no rows rather than a literal, so
    -- dbt/Postgres keep the column list under the same plan shape.
    --
    -- Named `_sdc_extracted_at`, NOT aliased to `_extracted_at`: this CTE stands
    -- in for `select * from raw_inv.suppliers`, so it has to carry the raw
    -- table's own column names. The `renamed` CTE below selects
    -- `_sdc_extracted_at` from here and re-aliases it itself, exactly as on the
    -- real branch.
    select null::text   as supplier_id,
           null::text   as supplier_name,
           null::text   as supplier_code,
           null::text   as fulfillment_model,
           null::numeric as lead_time_mean_days,
           null::numeric as lead_time_stddev_days,
           null::numeric as short_ship_rate,
           null::boolean as credit_eligible,
           null::integer as credit_window_days,
           null::integer as credit_settle_mean_days,
           null::integer as credit_settle_stddev_days,
           null::boolean as is_active,
           null::bigint as product_count,
           null::bigint as short_ship_count,
           -- NOT here: `source_relation_available` / `_extract_source` are computed
           -- in `renamed` below, after the if/else block. Emitting them only
           -- on this branch is the defect this file was fixed for (t_e242247b) —
           -- `renamed` selects them unconditionally, so the model compiled ONLY on
           -- the degraded path and failed on the real one with
           --   column "source_relation_available" does not exist
           null::text   as _sdc_extracted_at
    where 1 = 0

    {% endif %}

),

-- ids stay TEXT: every other inv staging model does the same
-- (stg_inv_stock_levels, stg_inv_shrinkage_events), and the raw landzone holds
-- TEXT because grocery_ingest_api._ensure_table builds each raw table from the
-- API JSON payload.
--
-- `created_at` / `updated_at` are not served by this route (verisim's SELECT
-- covers supplier_id through is_active plus the two correlated counts), so they
-- are not selected here. The freshness contract for this relation is the raw
-- landzone's own `_sdc_extracted_at`, exactly as for every other source — which
-- is the ingest clock and is the honest one to judge staleness on anyway, since it
-- records when data-lab last read the source rather than when the generator wrote
-- the vendor row.
renamed as (
    select
        supplier_id,
        supplier_name,
        supplier_code,
        fulfillment_model,
        -- The promise, and the spread around it. Kept as NUMERIC because the
        -- source is NUMERIC(4,1): a one-decimal day count is a mean over many
        -- orders, and casting it to an int here would round the promise away and
        -- make the slippage comparison in the mart off by up to half a day.
        lead_time_mean_days::numeric                 as lead_time_mean_days,
        lead_time_stddev_days::numeric               as lead_time_stddev_days,
        short_ship_rate::numeric                     as short_ship_rate,
        -- BOOLEAN, because the degraded branch above declares null::boolean and
        -- because mart_vendor_performance reads these as terms, not strings. The
        -- raw landzone holds TEXT (grocery_ingest_api._ensure_table builds every
        -- raw column from the API JSON), and the source sends lowercase
        -- 'true'/'false', so the cast is exact. Without it the two branches of
        -- this model would disagree on the published type.
        credit_eligible::boolean                     as credit_eligible,
        credit_window_days::int                      as credit_window_days,
        credit_settle_mean_days::int                 as credit_settle_mean_days,
        credit_settle_stddev_days::int               as credit_settle_stddev_days,
        is_active::boolean                           as is_active,
        -- Route-level convenience counts, NOT columns of inv.suppliers. Carried
        -- because the API serves them and a BI consumer may want them, but the
        -- mart counts its own products from stg_inv_products: this tally is
        -- computed by a correlated subquery at request time and is only as fresh
        -- as the suppliers route read.
        product_count::bigint                       as product_count,
        short_ship_count::bigint                    as short_ship_count,
        -- Which branch produced this row. NOT business data; nothing should filter
        -- on it, but mart_vendor_performance carries it so a populated mart can
        -- say which inputs were live when it was built.
        --
        -- COMPUTED HERE, after the if/else block, and not inside the degraded
        -- branch. These are Jinja literals, not columns, so they need no source
        -- reference and are valid on both branches. The other three guarded inv
        -- models already had this shape (see stg_inv_dsd_delivery_items); this one
        -- did not, which is why it was the only guarded model that failed with
        --   column "source_relation_available" does not exist
        {{ 'true' if relation_exists else 'false' }} as source_relation_available,
        {{ "'inv.suppliers'" if relation_exists else "'absent'" }} as _extract_source,
        _sdc_extracted_at                           as _extracted_at
    from source
)

select * from renamed
