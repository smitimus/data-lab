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
-- `scheduled_window` is served as a bare TIME, unlike the schedule route's
-- 'HH24:MI' strings: it is nullable because the generator does not always set it.
-- A NULL window means "no window recorded", NOT "arrived outside every window",
-- so `within_scheduled_window` is NULL rather than false in that case — a
-- consumer must be able to tell "we cannot say" from "it was late".
--
-- DEGRADES TO AN EMPTY SET ON A SLOT WHOSE SOURCE PREDATES t_57b1a1ab — see the
-- header of stg_inv_suppliers.sql for the full argument (HTTP 404 on dev 106 and
-- test 107, measured 2026-10-04). Empty means the slot's source predates the
-- card, NOT "no DSD vendor ever delivered".

{% set relation_exists = raw_relation_exists('raw_inv', 'dsd_deliveries', 'dsd_delivery_id') %}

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
        delivery_date,
        delivered_at::timestamptz                  as delivered_at,
        nullif(scheduled_window, '')::time         as scheduled_window,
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
        extract(isodow from delivered_at)::smallint - 1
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
