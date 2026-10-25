-- SEMA-30 (dbt mirror): a store order must never carry a SKU that a DSD vendor
-- delivers direct.
--
-- WHY THIS EXISTS. Before verisim t_d59b551f a DSD vendor's catalogue was ordered
-- from OUR warehouse as well as delivered by their own truck, so the same SKU had
-- two replenishment channels and a pick shortfall at our dock was recorded
-- `detected_source = 'receiving'` against a vendor whose row says direct-store-
-- delivery only (SEMA-16: 37 offenders on a fresh origin/main seed, 672 warehouse
-- order lines for a DSD SKU in a 7-day backfill). The upstream fix makes
-- `ordering.check_and_create_orders` skip an ACTIVE dsd vendor's SKUs, so the
-- vendor's own drop is the only replenishment. SEMA-30 publishes that invariant;
-- SEMA-16 keeps its own, unchanged, meaning.
--
-- The generator harness already asserts this against the source. This is the
-- dbt-side mirror, and it is worth having because the failure it catches is a
-- SHAPE, not a count: the order book still reconciles perfectly while the
-- channel split silently regresses, and no other test looks at which vendor a
-- store order line belongs to.
--
-- HOW THE VENDOR IS RESOLVED. `/grocery/inventory/products` does not serve
-- `inv.products.supplier_id`, so on a slot whose source still omits it
-- `stg_inv_products.supplier_id` is a typed NULL with `supplier_id_available =
-- false`; the link is then the denormalised `supplier_name`, which the source
-- writes in the same statement as the id (harness SEMA-27 keeps the two in
-- agreement). Both branches are joined below, so this test does not go vacuous
-- the day the route starts serving the id — and it does not silently pass on a
-- slot where the name join is the only link either.
--
-- MEASURED on CT107 (2026-10-25, 30-day reseed + full reload on the t_d59b551f
-- image): 0 offending lines out of 21,462 store order lines, 81 orders, 4 stores;
-- `raw_inv.suppliers` holds 7 rows with 7 distinct names, so the name join is
-- 1:1 and cannot fan out. Source side, same instant: SEMA-30 = 0 offenders.
--
-- VACUOUS on a slot predating the vendor layer (t_57b1a1ab): both sides degrade
-- to zero rows and this returns nothing. That is stated rather than guarded —
-- there is no order data to contradict it on such a slot.

with lines as (
    select
        l.item_id,
        l.order_id,
        l.product_id,
        l.quantity_effective
    from {{ ref('stg_ordering_store_order_items') }} l
),

products as (
    select
        p.product_id,
        p.supplier_name,
        p.supplier_id,
        p.supplier_id_available
    from {{ ref('stg_inv_products') }} p
),

suppliers as (
    select
        s.supplier_id,
        s.supplier_name,
        s.fulfillment_model,
        coalesce(s.is_active, false) as is_active
    from {{ ref('stg_inv_suppliers') }} s
)

select
    l.item_id,
    l.order_id,
    l.product_id,
    pr.supplier_name,
    pr.supplier_id_available,
    'a store order carries a SKU an active DSD vendor delivers direct' as failure
from lines l
join products pr
    on pr.product_id = l.product_id
join suppliers s
    on (pr.supplier_id is not null and s.supplier_id = pr.supplier_id)
    or (pr.supplier_id is null and s.supplier_name = pr.supplier_name)
where s.fulfillment_model = 'dsd'
  and s.is_active
