-- Direct Store Delivery drops: one row per drop of a vendor's own truck at a
-- store (verisim t_57b1a1ab). Grain: one row per dsd_delivery_id.
--
-- WHY A DSD DELIVERY IS NOT AN inv.receipts ROW. A DSD pallet never rides one of
-- our transport.loads and never crosses a receiving dock — the vendor's driver
-- puts it on our shelf. Modelling it as a receipt would count the same goods
-- twice (once on our truck, once on the vendor's) and would invent a receiving
-- event that did not happen. This is the inbound channel for the perishable half
-- of the catalogue, which otherwise arrived by a mechanism no table described:
-- before t_57b1a1ab a DSD delivery was not in the data at all, and the goods it
-- brought appeared from nowhere.
--
-- `total_units` / `total_value` / `line_count` are the source's own rolled-up
-- figures and the source does NOT constrain them to its items — so
-- assert_dsd_delivery_reconciles_with_items.sql (SEMA-24) asserts they reconcile.
-- The gaps are computed here rather than left to the test so a consumer sees the
-- discrepancy on the row instead of having to re-derive it.
--
-- ON-TIME, AGAINST THE SCHEDULE. A DSD delivery is on time against the weekday
-- its schedule visits (stg_inv_supplier_delivery_schedules), not against a
-- wall-clock promise. `delivery_weekday_iso` is delivered_at's weekday in the SAME
-- Monday=0 convention as the schedule column — see
-- stg_inv_supplier_delivery_schedules.sql for why Postgres's Sunday=0
-- `extract(dow)` must not be compared against either of them.
--
-- `scheduled_window` — A SOURCE-CONTRACT GAP, NOT A TYPO, AND IT IS GUARDED HERE.
-- `inv.dsd_deliveries.scheduled_window TIME` exists in verisim's schema
-- (generator/schema.sql, measured 2026-10-25 on test CT107) but the route
-- `/inventory/dsd-deliveries` does NOT project it: its SELECT list runs
-- dsd_delivery_id, schedule_id, supplier_id, supplier_name, location_id,
-- location_name, delivery_date, delivered_at, total_units, total_value,
-- line_count, created_at — no window. The raw landzone is built FROM that
-- payload (grocery_ingest_api._ensure_table), so the column is absent from
-- raw_inv.dsd_deliveries even though the source table has it. That is why this
-- model failed with `column "scheduled_window" does not exist` the first time its
-- real branch ever compiled (t_e242247b).
--
-- Decision: KEEP the column and guard its presence, rather than dropping it.
-- The column is meant to be served — the omission is on the route side — so
-- dropping it here would guarantee a second data-lab change when verisim fixes
-- the route. The probe is `_relation_column_names` (macros/pos_elasticity_columns.sql),
-- the same compile-time column test that already handles a column the POS API
-- stopped sending, and the same shape as `raw_relation_exists` for the relation
-- itself. While the route omits it the model emits NULL, which is the only
-- honest value available, and `scheduled_window_available` says WHY the NULL is
-- there so a consumer cannot read "the driver had no window" into data that has
-- no window column at all.
--
-- When verisim adds the column to the route AND the slot is reseeded, the probe
-- finds it and this model needs no change.
--
-- SEMANTICS ONCE SERVED: a TIME, not the schedule route's 'HH24:MI' string, and
-- nullable because the generator does not always set it. A NULL window means "no
-- window recorded", NOT "arrived outside every window" — so a within-window flag
-- must be NULL rather than false in that case, and a consumer has to be able to
-- tell "we cannot say" from "it was late". `scheduled_window_available` is the
-- second half of that pair and must be checked before reading the NULL.
--
-- DEGRADES TO AN EMPTY SET ON A SLOT WHOSE SOURCE PREDATES t_57b1a1ab — see the
-- header of stg_inv_suppliers.sql for the full argument (HTTP 404 on dev 106 and
-- test 107, measured 2026-10-04). Empty means the slot's source predates the
-- card, NOT "no DSD vendor ever delivered".

{% set relation_exists = raw_relation_exists('raw_inv', 'dsd_deliveries', 'dsd_delivery_id') %}
{% set window_served = 'scheduled_window' in _relation_column_names('raw_inv', 'dsd_deliveries', ['dsd_delivery_id', 'scheduled_window']) %}
{# A TERNARY, deliberately, not an if/else block. tools/check_degraded_branch_shape.py
   splits the model on the if/else tokens and takes arms 1 and 2 as the (real,
   degraded) source branches, so a second if/else inside `renamed` makes it read the
   wrong arms and it stops being able to find the degraded branch at all (measured:
   it reported stg_inv_dsd_deliveries as unbreakable). The other three guarded
   models compute their provenance flags in `renamed` as ternaries for the same
   reason. #}
{% set scheduled_window_expr = "nullif(scheduled_window, '')::time" if window_served else "null::time" %}

with source as (

    {% if relation_exists %}

    select * from {{ source('raw_inv', 'dsd_deliveries') }}

    {% else %}

    select null::text   as dsd_delivery_id,
           null::text   as schedule_id,
           null::text   as supplier_id,
           null::text   as supplier_name,
           null::text   as location_id,
           null::text   as location_name,
           null::date   as delivery_date,
           null::timestamptz as delivered_at,
           null::text   as scheduled_window,
           null::numeric as total_units,
           null::numeric as total_value,
           null::integer as line_count,
           null::text   as _sdc_extracted_at
    where 1 = 0

    {% endif %}

),

-- ids stay TEXT, as in every other inv staging model: the raw landzone holds TEXT
-- because grocery_ingest_api._ensure_table builds each raw table from the API JSON
-- payload.
--
-- `supplier_name` / `location_name` are display copies joined in by the route, not
-- columns of inv.dsd_deliveries.
renamed as (
    select
        dsd_delivery_id,
        schedule_id,
        supplier_id,
        location_id,
        supplier_name,
        location_name,
        -- ::date, because the degraded branch declares null::date and the raw
        -- landzone holds TEXT. Left bare, the branches would publish different
        -- types for the same column (t_e242247b).
        delivery_date::date,
        delivered_at::timestamptz                  as delivered_at,
        -- Guarded by the compile-time column probe above: only reference the column
        -- when the raw relation has it. See the header — the source table has it,
        -- the route does not send it.
        {{ scheduled_window_expr }}                as scheduled_window,
        -- The reason `scheduled_window` may be NULL. TRUE = the route served the
        -- column, so a NULL means "no window recorded"; FALSE = the route does not
        -- serve it at all, so a NULL means "this slot cannot answer the question".
        -- Check this before reading the NULL (see the header).
        {{ 'true' if window_served else 'false' }} as scheduled_window_available,
        -- The route's own `delivery_date` is the source column; the timestamp below
        -- is derived from `delivered_at` so a mart has one clock to group by. They
        -- can disagree if the generator writes the row before it stamps
        -- delivered_at, so the test asserts they do not.
        delivered_at::date                         as delivered_date,
        total_units::numeric(12,3)                 as total_units,
        total_value::numeric(14,2)                 as total_value,
        line_count::int                            as line_count,
        -- Monday = 0, matching inv.supplier_delivery_schedules.delivery_weekday
        -- and Python's datetime.weekday(). NOT extract(dow) (Sunday = 0).
        --
        -- ::timestamptz ON THE OPERAND: `delivered_at` is TEXT in the raw landzone
        -- (the alias on the line above is a SIBLING and invisible here), so a bare
        -- `extract(isodow from delivered_at)` is date_part(unknown, text), which
        -- does not exist. Latent for the same reason as everything else here — it
        -- only compiled while the degraded branch supplied a real timestamptz.
        extract(isodow from delivered_at::timestamptz)::smallint - 1
                                                     as delivery_weekday_iso,
        _sdc_extracted_at                          as _extracted_at,
        -- Which branch produced this row. NOT business data; nothing filters on
        -- it. See stg_inv_short_ship_events for why it is here.
        {{ 'true' if relation_exists else 'false' }} as source_relation_available,
        {{ "'inv.dsd_deliveries'" if relation_exists else "'absent'" }}
                                                     as _extract_source
    from source
)

select * from renamed
