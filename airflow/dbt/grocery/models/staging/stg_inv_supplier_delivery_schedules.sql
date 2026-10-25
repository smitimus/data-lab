-- When each DSD vendor visits each store (verisim t_57b1a1ab).
-- Grain: one row per (supplier_id, location_id, delivery_weekday) — the source's
-- own UNIQUE constraint, mirrored here as the staging grain.
--
-- WHAT THIS TABLE IS FOR. A DSD delivery is on time against the weekday its
-- schedule visits, not against a wall-clock promise, so a vendor-performance mart
-- needs the schedule to compute on-time at all. It is the commitment the delivery
-- is measured against; without it "on time" would have to be invented.
--
-- THE WEEKDAY CONVENTION, AND WHY IT IS THE EASIEST THING HERE TO GET WRONG.
-- `delivery_weekday` is 0..6 with MONDAY = 0, matching Python's
-- `datetime.weekday()` (verisim harness check SEMA-26 asserts a delivery only
-- lands on a weekday its schedule actually visits). It is NOT Postgres's
-- `extract(dow from ...)`, which numbers SUNDAY = 0 and shifts every other day by
-- one. A mart that compared `extract(dow)` against this column would conclude
-- that every delivery landed on the wrong weekday, and the resulting "zero
-- on-time deliveries" would look like a catastrophic vendor failure rather than an
-- off-by-one in the query. `delivery_weekday_iso` below carries the same number
-- with the name that says which convention it is, and the singular test
-- assert_dsd_delivery_lands_on_scheduled_weekday.sql asserts against THAT column
-- specifically so the convention is pinned in one place.
--
-- `delivery_window_start` / `delivery_window_end` arrive from the route as
-- 'HH24:MI' strings (verisim wraps them in TO_CHAR), because a Postgres TIME does
-- not survive a JSON round trip as a time. They are cast back to `time` here so a
-- consumer can subtract them for a window width instead of parsing strings.
--
-- DEGRADES TO AN EMPTY SET ON A SLOT WHOSE SOURCE PREDATES t_57b1a1ab — see the
-- header of stg_inv_suppliers.sql for the whole argument (404 on both slots,
-- measured 2026-10-04; one unbuilt relation takes `dbt run --select staging` down
-- because that is one invocation). Empty here means the slot's source predates the
-- card, NOT "no DSD vendor ever visits".

{% set relation_exists = raw_relation_exists('raw_inv', 'supplier_delivery_schedules', 'schedule_id') %}

with source as (

    {% if relation_exists %}

    select * from {{ source('raw_inv', 'supplier_delivery_schedules') }}

    {% else %}

    select null::text   as schedule_id,
           null::text   as supplier_id,
           null::text   as supplier_name,
           null::text   as supplier_code,
           null::text   as location_id,
           null::text   as location_name,
           null::smallint as delivery_weekday,
           null::text   as window_start,
           null::text   as window_end,
           null::boolean as is_active,
           null::text   as _sdc_extracted_at
    where 1 = 0

    {% endif %}

),

-- ids stay TEXT, as in every other inv staging model: the raw landzone holds TEXT
-- because grocery_ingest_api._ensure_table builds each raw table from the API JSON
-- payload.
--
-- `supplier_name` / `supplier_code` / `location_name` are display copies joined in
-- by the route, not columns of inv.supplier_delivery_schedules. They are carried
-- so a BI consumer does not have to join to render a schedule, and they must
-- agree with stg_inv_suppliers / stg_locations — which is not asserted, because a
-- name joined from another table is not a property of THIS row and asserting it
-- here would test the join the route already performs.
renamed as (
    select
        schedule_id,
        supplier_id,
        location_id,
        delivery_weekday::smallint                as delivery_weekday,
        -- The same number, named for the convention it follows. A mart or a test
        -- that wants to join it to Postgres's `extract(dow)` must convert, and
        -- this column is where that conversion is supposed to be visible.
        delivery_weekday::smallint                as delivery_weekday_iso,
        -- 'HH24:MI' -> time. The route TO_CHARs these because a TIME does not
        -- survive JSON as a time; cast back so a consumer can compute a window
        -- width arithmetically.
        nullif(window_start, '')::time             as delivery_window_start,
        nullif(window_end, '')::time               as delivery_window_end,
        -- ::boolean, because the degraded branch declares null::boolean and the
        -- raw landzone holds TEXT. mart_vendor_performance uses this column as a
        -- PREDICATE (`count(*) filter (where s.is_active)`), so an uncast TEXT here
        -- compiles as a view and then fails the mart — the two-branch type
        -- disagreement again (t_e242247b).
        is_active::boolean                        as is_active,
        supplier_name,
        supplier_code,
        location_name,
        _sdc_extracted_at                         as _extracted_at
    from source
)

select * from renamed
