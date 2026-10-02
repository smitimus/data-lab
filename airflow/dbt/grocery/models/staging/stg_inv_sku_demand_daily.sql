-- Per store-SKU-day demand ledger: what was asked for, what was rung up, and
-- what was lost (verisim t_959cd040). Grain: one row per
-- (location_id, product_id, demand_date) — the source's own primary key, which
-- is COMPOSITE (generator schema.sql: PRIMARY KEY (location_id, product_id,
-- demand_date)). There is no surrogate id, and the route serves none, so the
-- raw table's key is the same triple (see `_pk_cols` in
-- airflow/dags/grocery_ingest_api.py).
--
-- DEGRADES TO AN EMPTY SET ON A SLOT WHOSE SOURCE PREDATES t_959cd040 — same
-- reason and same mechanism as stg_inv_stockout_events, which carries the full
-- explanation. Short version: both slots currently run an image whose data dir
-- predates the change, `schema.sql` only runs on an empty database, so the
-- relation is absent until a wipe+reseed or a fresh deploy. Referencing it
-- unconditionally would fail at PARSE and take the whole staging layer with it
-- (`dbt run --select staging` is one invocation).
--
-- WHY A MART MUST NOT ADD UP THIS TABLE ACROSS DAYS. The source ACCUMULATES:
-- `ON CONFLICT (location_id, product_id, demand_date) DO UPDATE SET
-- requested_units = requested_units + EXCLUDED.requested_units`, and the adds
-- are commutative, so the total is the same whichever tick landed first. The
-- consequence for an analyst is that a day's row is CORRECT only after every
-- tick that day has flushed — a realtime tick and a backfill hour can both
-- land on the same day (the generator's own comment says so). This is why the
-- `last_updated` column is carried through rather than dropped: it is how a
-- consumer can tell a settled day from one still being written, and it is the
-- insert clock `BACKDATING_SOURCE_CLOCKS` registers for the ingest's reach
-- guard.

{% set relation_exists = raw_relation_exists('raw_inv', 'sku_demand_daily', 'demand_date') %}

with source as (

    {% if relation_exists %}

    select * from {{ source('raw_inv', 'sku_demand_daily') }}

    {% else %}

    -- Typed empty set; see stg_inv_stockout_events.sql for why this is the
    -- honest degradation and what an empty result must not be read as.
    select null::text   as location_id,
           null::text   as location_name,
           null::text   as product_id,
           null::text   as product_name,
           null::text   as category,
           null::date   as demand_date,
           null::numeric as requested_units,
           null::numeric as fulfilled_units,
           null::numeric as lost_units,
           null::numeric as lost_value,
           null::int    as line_count,
           null::timestamptz as last_updated,
                      null::text   as _sdc_extracted_at
               -- Named _sdc_extracted_at above, not _extracted_at: this CTE stands in for
               -- `select * from raw_inv.sku_demand_daily` and so must carry the RAW table's
               -- column names. `renamed` below re-aliases it to _extracted_at itself, as it
               -- does on the real branch — aliasing it here makes the CTE's output name
               -- _extracted_at and Postgres then raises
               -- `column "_sdc_extracted_at" does not exist`. Same defect, same fix as
               -- stg_inv_stockout_events.sql, found by the same dbt build.
               where 1 = 0

    {% endif %}

),

renamed as (
    select
        -- ids stay TEXT, like every other inv staging model.
        location_id,
        location_name,
        product_id,
        product_name,
        category,
        -- already a DATE upstream; the cast documents that this grain column is
        -- a date and not a timestamp, which is what the composite key means.
        demand_date::date                          as demand_date,
        requested_units::numeric                   as requested_units,
        fulfilled_units::numeric                   as fulfilled_units,
        lost_units::numeric                        as lost_units,
        lost_value::numeric(14,2)                  as lost_value,
        line_count::int                            as line_count,
        -- Shortfall rate, the number a replenishment model actually sorts on.
        -- Guarded on a non-zero requested_units because a day with no demand
        -- has no rate to report, and dividing would raise rather than return
        -- null: Postgres evaluates 0/0 as an error, and a demand-ledger model
        -- must not fail the build over an empty shelf.
        case
            when requested_units::numeric > 0
                then round((lost_units::numeric / requested_units::numeric)::numeric, 4)
        end                                         as lost_unit_rate,
        -- The same ratio in value terms, priced at the price of record the
        -- generator used for lost_value. Null for the same reason.
        case
            when requested_units::numeric > 0
                then lost_value::numeric / requested_units::numeric
        end                                         as lost_value_per_requested_unit,
        last_updated::timestamptz                  as last_updated,
        _sdc_extracted_at                          as _extracted_at
    from source
)

select * from renamed