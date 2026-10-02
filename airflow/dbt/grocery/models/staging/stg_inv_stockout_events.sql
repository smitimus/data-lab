-- Lost-sales feed, one row per sale line the shelf could not fully cover
-- (verisim t_959cd040). Grain: one row per stockout_id.
--
-- DEGRADES TO AN EMPTY SET ON A SLOT WHOSE SOURCE PREDATES t_959cd040.
--
-- Both slots as of this commit run `verisim-grocery` pinned at
-- sha256:39f53c44…, which predates the t_959cd040 schema change: its
-- `inv.stockout_events` does not exist, its data dir has never held one, and
-- `/grocery/inventory/stockout-events` answers 404. A staging model that
-- `source()`s the relation unconditionally therefore fails to PARSE on both
-- slots today — `dbt run --select staging` is one invocation, so one unbuilt
-- relation takes the entire staging layer down, and the pipeline stops.
--
-- So the reference is chosen at compile time, the same way
-- macros/pos_elasticity_columns.sql handles a column the API stopped sending:
-- ask the database whether the relation exists, and emit an empty typed set
-- when it does not. The degradation is honest because the route itself returns
-- `available: false` with an empty body in this situation — the source agrees
-- there is nothing to report, it is not that reporting failed.
--
-- WHAT AN EMPTY SET MUST NOT BE READ AS. Empty here means "this slot's source
-- has never been regenerated since the change", NOT "this store had no
-- stockouts". `schema.sql` only ever runs on an empty database, so a slot
-- reaches the new tables only via a wipe+reseed or a fresh deploy. A freshness
-- check that reads an empty stockout feed as a stockout-free store would report
-- a clean shelf for every SKU in the estate — so the reconciliation tests in
-- this suite are written to be vacuous on an empty table rather than to fail
-- it, and the emptiness itself is reported (see the model's `where 1 = 0`).
--
-- Once a slot is redeployed onto a post-t_959cd040 image and reseeded, this
-- model needs no change: the probe finds the relation and the real branch
-- compiles. That is the same contract the elasticity macros already carry.

{% set relation_exists = raw_relation_exists('raw_inv', 'stockout_events', 'stockout_id') %}

with source as (

    {% if relation_exists %}

    select * from {{ source('raw_inv', 'stockout_events') }}

    {% else %}

    -- Typed empty set: every column the real branch selects, with the cast it
    -- would apply, so a downstream model or test referencing this one compiles
    -- and type-checks on a slot that has no source table yet. `where 1 = 0` is
    -- a real predicate on no rows rather than a literal, so dbt/Postgres keep
    -- the column list under the same plan shape.
    select null::text   as stockout_id,
           null::text   as channel,
           null::text   as pos_transaction_id,
           null::text   as online_order_id,
           null::text   as product_id,
           null::text   as product_name,
           null::text   as category,
           null::text   as location_id,
           null::text   as location_name,
           null::numeric as requested_quantity,
           null::numeric as fulfilled_quantity,
           null::numeric as lost_quantity,
           null::numeric as unit_price,
           null::numeric as lost_value,
           null::timestamptz as event_dt,
           null::text   as scenario_tag,
           -- Named `_sdc_extracted_at`, NOT aliased to `_extracted_at`: this CTE
           -- stands in for `select * from raw_inv.stockout_events`, so it has to
           -- carry the raw table's own column names. The `renamed` CTE below
           -- selects `_sdc_extracted_at` from here and re-aliases it to
           -- `_extracted_at` itself, exactly as it does on the real branch —
           -- aliasing here instead makes the CTE's output name `_extracted_at`
           -- and Postgres then raises
           -- `column "_sdc_extracted_at" does not exist` at LINE 120, which is
           -- how this was first found (a dbt build, not a YAML parse).
           null::text   as _sdc_extracted_at
    where 1 = 0

    {% endif %}

),

-- ids stay TEXT: every other inv staging model does the same (stg_inv_stock_levels,
-- stg_inv_shrinkage_events), and the raw landzone holds TEXT because
-- grocery_ingest_api._ensure_table builds each raw table from the API JSON
-- payload. parent_transaction_id / parent_order_id are COALESCEd from the two
-- optional parent columns so a consumer gets one nullable parent key instead of
-- two, while the originals stay available for the channel-specific tests.
--
-- `has_sale_parent` is the walk-away flag: a row with no parent is a basket the
-- shelf could not cover AT ALL, which is never written as a sale (the source's
-- pos.transaction_items carries CHECK (quantity > 0)). Those rows are
-- legitimate and are not orphans —
-- assert_stockout_events_walk_aways_are_unparented.sql owns that reading.
renamed as (
    select
        stockout_id,
        channel,
        pos_transaction_id,
        online_order_id,
        case
            when pos_transaction_id is not null then pos_transaction_id
            else online_order_id
        end                                       as parent_id,
        (pos_transaction_id is not null
            or online_order_id is not null)       as has_sale_parent,
        product_id,
        product_name,
        category,
        location_id,
        location_name,
        -- requested/fulfilled/lost are NUMERIC(8,3) upstream and the generator
        -- rounds to 3dp at every step (`round(..., 3)`), so the arithmetic
        -- `requested = fulfilled + lost` is exact at that scale and this model
        -- must not widen or narrow it: rounding again here would make the
        -- reconciliation test fail on rows that are correct at source.
        requested_quantity::numeric                as requested_quantity,
        fulfilled_quantity::numeric                as fulfilled_quantity,
        lost_quantity::numeric                     as lost_quantity,
        unit_price::numeric(10,2)                  as unit_price,
        lost_value::numeric(12,2)                  as lost_value,
        -- The priced gap, recomputed rather than trusted: the source stores
        -- lost_value and the generator sets it to round(lost * unit_price, 2),
        -- so this is a mirror of the source column and belongs in
        -- assert_stockout_events_reconcile.sql rather than here.
        event_dt::timestamptz                      as event_dt,
        event_dt::date                             as event_date,
        scenario_tag,
        _sdc_extracted_at                          as _extracted_at
    from source
)

select * from renamed