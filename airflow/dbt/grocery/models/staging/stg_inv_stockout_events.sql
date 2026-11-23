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
{% set line_parents = stockout_line_parents_present() %}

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
           null::text   as pos_transaction_item_id,
           null::text   as online_order_item_id,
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
--
-- THE LINE-GRAIN PARENT (verisim t_09e8b318). The two `*_parent_id` columns above
-- are BASKET grain and name the sale; `pos_transaction_item_id` /
-- `online_order_item_id` are LINE grain and name the exact rung-up line, and are
-- set iff that line exists to name, i.e. iff `fulfilled_quantity > 0`. Three
-- shapes, all of them real, and only the line parent tells them apart:
--
--   basket + line  -> a PARTIAL LINE: this line rung up short
--   basket only    -> a PARTIAL BASKET: the shopper bought the other lines and
--                     this product was simply missing. `pos.transaction_items`
--                     carries CHECK (quantity > 0), so a line covered 0 units is
--                     dropped from the basket and leaves no row to name.
--   neither        -> a WALK-AWAY: the whole basket was short, so no sale exists
--
-- Measured on CT107 (2026-10-04, before the columns landed) of 84,665 parented POS
-- stockouts, 83,312 sat at fulfilled_quantity = 0 with 1-14 other lines in the
-- basket; on dev/106 (2026-11-23) it is 88,356 of 90,259 parented POS rows and
-- 22,523 of 23,268 parented online ones. Those are the partial baskets, and a
-- `has_sale_parent -> fulfilled > 0` invariant on the BASKET parent is therefore
-- not an invariant at all — it is the misreading this model used to encode.
--
-- THE TWO COLUMNS ARE PROBED, NOT ASSUMED. This model projects an explicit column
-- list, so referencing the line parents unconditionally on a slot whose source
-- predates t_09e8b318 would raise `column "pos_transaction_item_id" does not
-- exist` and take the ENTIRE staging layer down with it (one `dbt run --select
-- staging` builds all of it). `stockout_line_parents_present()` asks the database
-- instead, and both the real and the empty branch emit the columns either way so
-- every consumer below and every test referencing this model keeps compiling:
-- a slot that has not been reconciled yet gets NULL line parents, which is the
-- truthful reading for its rows — every one of them predates the change.
--
-- The DERIVED flags are outside that conditional deliberately. A test that reads
-- `has_line_parent` must compile on a slot where the column does not exist, or
-- the degrade path stops being a degrade: `dbt test` fails on a missing column
-- rather than passing vacuously. (Measured — this is exactly the failure the
-- first cut of this model produced on CT106: `column "has_line_parent" does not
-- exist`.) The flag is then simply always false there, which is the truthful
-- reading, and the per-line arm of the walk-away test has nothing to assert.
--
-- (Note for the next editor: a Jinja delimiter inside a `--` SQL comment is STILL
-- parsed — dbt fails with `Expected an expression, got 'end of statement block'`
-- at the comment, not at the tag. Measured. Keep delimiters out of comments.)
--
-- WHY THE LINE COLUMNS ARE RENAMED IN THEIR OWN CTE. Postgres does not let a
-- select list reference another alias from the SAME select list, and on the
-- degrade path the two line columns are `null::text as …` renames introduced by
-- this very model — a bare reference resolves against the source relation
-- instead and raises `column "pos_transaction_item_id" does not exist`. Measured
-- on CT106. So `with_parents` fixes the two columns under their real names and
-- `renamed` derives the flags from THAT. This CTE is deliberately `select *` over
-- the source (NOT the explicit list the rest of the model uses) precisely so the
-- rename is the ONLY thing it changes: a column list here would need editing every
-- time the source grows one, which is the failure mode this card exists to fix.
-- It introduces no `_sdc_*` leakage because `renamed` still names every column.
with_parents as (

    -- `select *` plus, on the degrade path, the two missing columns as typed
    -- NULLs. Deliberately NOT an explicit list — see the note above. The
    -- starred relation is the raw landzone table, so `*` here does carry the
    -- `_sdc_*` columns, and that is harmless: `renamed` names every column it
    -- emits and nothing downstream reads a `_sdc_*` from this model.
    --
    -- THREE WAYS IN, and the third one is why this is not a bare `if not
    -- line_parents` guard: when the raw relation does not exist AT ALL the degraded
    -- `source` CTE below has ALREADY spelled the two line columns, so synthesising
    -- them here would emit each name twice and `renamed` would fail on an
    -- ambiguous reference. Measured by compiling this model with both probes
    -- forced false (t_e368c05f): the whole-model shape guard
    -- (tools/check_project_yaml.py) cannot see that, because it compares the
    -- empty branch against `renamed` and both are correct in isolation.
    {% if not line_parents and relation_exists %}

    -- Raw relation present, line columns absent: synthesise them as typed NULLs.
    -- The truth for rows written before the source change existed.
    select
        *,
        null::text    as pos_transaction_item_id,
        null::text    as online_order_item_id
    from source

    {% else %}

    -- Either the source already carries them (line_parents) or there is no
    -- source relation and the empty set already spells them (relation_exists
    -- false). Either way there is nothing to add.
    select
        *
    from source

    {% endif %}

),

renamed as (
    select
        stockout_id,
        channel,
        pos_transaction_id,
        online_order_id,
        pos_transaction_item_id,
        online_order_item_id,
        case
            when pos_transaction_id is not null then pos_transaction_id
            else online_order_id
        end                                       as parent_id,
        (pos_transaction_id is not null
            or online_order_id is not null)       as has_sale_parent,
        -- LINE grain, and channel-specific on purpose: on an online row
        -- `pos_transaction_item_id` is NULL BY CONSTRUCTION, so a single
        -- `has_line_parent` built on the POS column would report every online
        -- stockout as having no line parent — the same trap as reading an online
        -- row's walk-away off `pos_transaction_id`.
        --
        -- coalesce rather than `or ... is not null`: the two line columns are
        -- guaranteed disjoint by the source CHECK (`stockout_single_line_parent`),
        -- so coalesce picks the one that is set and is null exactly when neither
        -- is — one expression, one reading, and the same value the tests want.
        (coalesce(pos_transaction_item_id, online_order_item_id) is not null)
                                                            as has_line_parent,
        -- Which line, per channel. NULL on a partial basket and on a walk-away,
        -- and that is the truth: there is no line to name.
        coalesce(pos_transaction_item_id, online_order_item_id)
                                                            as line_parent_id,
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
    from with_parents
)

select * from renamed