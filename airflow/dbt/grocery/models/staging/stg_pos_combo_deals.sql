-- Combo deals. Mirror the WHOLE relation, retired deals included (t_27c2dcf7).
--
-- The raw table used to hold only the deals the source considered active, because
-- `/grocery/pos/combo-deals` defaults to `active_only=true`. `seed_combo_deals`
-- sets `is_active = FALSE` once `valid_until` passes and never deletes the row —
-- precisely because its redemptions stay on disk — so a deal used legitimately
-- and then retired on schedule dropped out of the API response while the
-- transaction_items referencing it stayed. Measured on the test slot: 4 rows
-- loaded, 8 referenced, 56,036 items on deals raw could not resolve. That was
-- never a source gap (`transaction_items.deal_id` has an enforced FK, and orphans
-- inside the source are 0), so the ingest now passes `active_only=false` and this
-- model sees all 8 — which is what lets the relationships test on `deal_id` be an
-- `error` again instead of a `warn` that absorbed a defect of our own making.
--
-- `is_active` is what makes the retired rows distinguishable, and it is not
-- derivable from `valid_until` on purpose: the source retires a deal on its own
-- clock, so a model that recomputed the flag would quietly disagree with the
-- source at the boundary. It arrives from the route (verisim 68fdea4). The ingest
-- inserts the intersection of the raw table's columns and the API's keys, so
-- `raw_pos.combo_deals` has to carry the column or the field is dropped and 8
-- rows read as 8 live deals — the column before the parameter, always.
--
-- CASCADE hazard when this view's column set changes: dbt materialises a staging
-- view as `drop view if exists ... cascade` + `create view`, so a single-model
-- `dbt run --select stg_pos_combo_deals` takes its dependents with it —
-- `mart_promotion_redemption` reads it through `select *`. The full `grocery_dbt`
-- is immune because STAGING_MODELS is ordered and rebuilds dependents after the
-- swap; an out-of-DAG single-model run is not. Same shape as the recorded
-- stg_pos_products -> stg_pos_transaction_items cascade.
with source as (
    select * from {{ source('raw_pos', 'combo_deals') }}
),

renamed as (
    select
        deal_id,
        name                                    as deal_name,
        description,
        deal_type,
        trigger_qty::int                        as trigger_qty,
        trigger_department                      as trigger_department_name,
        deal_price::numeric                     as deal_price,
        valid_from::date                        as valid_from,
        valid_until::date                       as valid_until,
        is_active::boolean                      as is_active
    from source
)

select * from renamed
