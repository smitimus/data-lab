-- The denormalised parent copy on a DSD ITEM must agree with its parent DELIVERY.
--
-- `inv.dsd_delivery_items` carries only dsd_item_id, dsd_delivery_id, product_id,
-- quantity_delivered, unit_cost, line_total and created_at. The supplier_id,
-- location_id, delivery_date, supplier_name and location_name that
-- stg_inv_dsd_delivery_items exposes are all reached by the API route through a
-- JOIN to inv.dsd_deliveries. They are carried here so a consumer can aggregate
-- lines without a second join — which means this test has to prove the copy is
-- faithful rather than trusting the route.
--
-- WHY IT MATTERS WHEN THE COPY IS WRONG. The mart groups DSD reliability by
-- (supplier, location). A line attributed to the wrong supplier is a missed drop
-- charged to a vendor who did not make it, and a line attributed to the wrong
-- location is a missed drop that never shows up in that store's on-time rate at
-- all — so the store looks clean while the shelf is empty. Neither failure raises
-- anything anywhere else in the suite, because every other test on this table is
-- satisfied by a self-consistent row.
--
-- VACUOUS on a slot predating t_57b1a1ab (both models degrade to zero rows).
-- The denormalised columns are NOT NULL-tested in staging.yml, precisely because
-- on a pre-card slot they come back as typed NULLs from the empty-set branch while
-- the rows that do exist are perfectly valid — a `relationships` test would be
-- vacuous there and load-bearing here, which is the wrong way round for a guard.

with items as (
    select * from {{ ref('stg_inv_dsd_delivery_items') }}
),

deliveries as (
    select * from {{ ref('stg_inv_dsd_deliveries') }}
)

select
    'item_supplier_mismatch'                       as failure_kind,
    i.dsd_item_id                                   as offending_id,
    i.dsd_delivery_id                               as context_a,
    i.supplier_id                                   as context_b,
    'item.supplier_id != parent delivery supplier_id ('
        || coalesce(d.supplier_id::text, 'no parent') || ')' as detail
from items i
join deliveries d
  on d.dsd_delivery_id = i.dsd_delivery_id
where i.supplier_id is distinct from d.supplier_id

union all

select
    'item_location_mismatch',
    i.dsd_item_id,
    i.dsd_delivery_id,
    i.location_id,
    'item.location_id != parent delivery location_id ('
        || coalesce(d.location_id::text, 'no parent') || ')'
from items i
join deliveries d
  on d.dsd_delivery_id = i.dsd_delivery_id
where i.location_id is distinct from d.location_id

union all

select
    'item_delivery_date_mismatch',
    i.dsd_item_id,
    i.dsd_delivery_id,
    i.delivery_date::text,
    'item.delivery_date != parent delivery_date ('
        || coalesce(d.delivery_date::text, 'no parent') || ')'
from items i
join deliveries d
  on d.dsd_delivery_id = i.dsd_delivery_id
where i.delivery_date is distinct from d.delivery_date

union all

-- An item whose parent delivery is absent. Reported separately from a MISMATCH
-- because this is a load gap (the delivery route and the item route walked
-- different windows) rather than a copy defect — and it is the failure mode a
-- partially-completed ingest produces, so it deserves its own name.
select
    'item_without_parent_delivery',
    i.dsd_item_id,
    i.dsd_delivery_id,
    i.supplier_id,
    'no parent delivery carries this dsd_delivery_id'
from items i
left join deliveries d
  on d.dsd_delivery_id = i.dsd_delivery_id
where d.dsd_delivery_id is null

union all

-- The source's UNIQUE (dsd_delivery_id, product_id): a delivery carries at most
-- one line per product. Two lines for the same product on one drop means the
-- upsert key was narrowed, so one of them silently overwrote the other.
select
    'duplicate_product_on_delivery',
    i.dsd_delivery_id,
    i.product_id,
    count(*)::text,
    'more than one line for the same (delivery, product)'
from items i
group by i.dsd_delivery_id, i.product_id
having count(*) > 1
