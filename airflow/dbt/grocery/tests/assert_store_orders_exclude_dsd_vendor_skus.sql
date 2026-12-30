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
-- SCOPED TO THE PRODUCT'S CURRENT VENDOR-ASSIGNMENT EPOCH (verisim t_6dde0c4a,
-- mirrored here by t_8f8f69c1). `stg_inv_products.supplier_id` is the product's
-- CURRENT vendor and `ordering.store_order_items` records no vendor of its own,
-- so a line raised while the shelf was on the warehouse channel cannot be told
-- by anything it carries from one raised on a DSD channel. When the verisim
-- 1.3.22 coverage repair (t_b5339905) moved Deli from the INACTIVE DSD vendor
-- FRFP — whose shelves fall back to warehouse ordering BY DESIGN, because
-- `ordering.check_and_create_orders` skips only an ACTIVE DSD vendor — to the
-- ACTIVE DSD vendor KEHE, every pre-existing Deli store-order line joined to
-- KEHE and read as SEMA-30: 15,795 rows on test/107 (all order_dt 2026-12-29)
-- and 15,826 on prod/109 (87 on 2026-12-28, 15,739 on 2026-12-29), all 45 Deli
-- SKUs, written 2026-12-29 11:05 .. 2026-12-30 00:59 — BEFORE that boot's
-- assignment at 07:15 / 07:20 EST. Those lines were lawful when raised and the
-- vendor that supplied them at the time is recorded nowhere, so the test scopes
-- them out rather than anyone re-pointing or deleting that history.
--
-- `supplier_assigned_at` is when THIS product's current vendor became its
-- vendor — the same seam SEMA-14 scopes to: it moves only when the seed
-- re-points `supplier_id`, never on a lead-time restatement. The clock compared
-- against it is `created_at`, the order row's WRITE instant, NOT `order_dt`, the
-- simulated business time: a backfilled order row is written NOW for a
-- historical `order_dt`, so an order_dt comparison would exclude every
-- backfilled line from the check. A live write-path bug — a wrong-channel order
-- raised under the current assignment — is written AFTER that assignment and is
-- still flagged; a fresh install has no history to scope out. Measured
-- 2026-12-30 on the 1.3.23 pin: test/107 15,795 offenders unscoped, 0 scoped;
-- prod/109 15,826 unscoped, 0 scoped.
--
-- WHAT CHANGES WHEN THE EPOCH COLUMN IS UNAVAILABLE (pre-1.3.23 ingest). The
-- verisim 1.3.23 route projects `supplier_assigned_at` behind a `_has_column`
-- guard, so an older image — or a raw table loaded before the new payload was
-- ingested — has no such COLUMN on `raw_inv.products`. `stg_inv_products`
-- probes for it and publishes a typed NULL plus `supplier_assigned_at_available
-- = false` there (the same degradation shape as `supplier_id_available`). This
-- test MUST NOT silently drop the predicate on such a slot: `NULL >= NULL` is
-- NULL, so the naive predicate would return 0 rows and read as green. Instead
-- the epoch clause is DISJUNCTIVE and falls back to the unscoped check the test
-- had before the epoch existed — every active-DSD line is flagged, precisely
-- the state that caught the Deli history unscoped. The same fail-closed rule
-- keeps a row in scope when the column is present but the epoch is NULL, or
-- when the order row's write clock is NULL (a missing parent order): an absent
-- clock cannot exonerate a line.
--
-- HOW THE VENDOR IS RESOLVED. `/grocery/inventory/products` serves
-- `inv.products.supplier_id` from verisim 1.3.23+ (and not on older images), so
-- on a slot whose source still omits it `stg_inv_products.supplier_id` is a
-- typed NULL with `supplier_id_available = false`; the link is then the
-- denormalised `supplier_name`, which the source writes in the same statement as
-- the id (harness SEMA-27 keeps the two in agreement). Both branches are joined
-- below, so this test does not go vacuous the day the route starts serving the
-- id — and it does not silently pass on a slot where the name join is the only
-- link either.
--
-- SEVERITY. `dbt_project.yml` sets `tests: +severity: error` and this test
-- inherits it. Do NOT demote it to warn or disable it: a wrong-channel order is
-- a real defect, and the epoch scope exists to keep the test meaningful on real
-- history, not to make it quieter.
--
-- MEASURED on CT107 (2026-10-25, 30-day reseed + full reload on the t_d59b551f
-- image): 0 offending lines out of 21,462 store order lines, 81 orders, 4 stores;
-- `raw_inv.suppliers` holds 7 rows with 7 distinct names, so the name join is
-- 1:1 and cannot fan out. Source side, same instant: SEMA-30 = 0 offenders.
--
-- VACUOUS on a slot predating the vendor layer (t_57b1a1ab): both sides degrade
-- to zero rows and this returns nothing. That is stated rather than guarded —
-- there is no order data to contradict it on such a slot.
--
-- A fixture harness pins the epoch class, the degraded-epoch fallback and the
-- after-assignment teeth in CI: `ci/tests/test_sema30_epoch_gate.py`.

with lines as (
    select
        l.item_id,
        l.order_id,
        l.product_id,
        l.quantity_effective
    from {{ ref('stg_ordering_store_order_items') }} l
),

orders as (
    select
        o.order_id,
        o.created_at
    from {{ ref('stg_ordering_store_orders') }} o
),

products as (
    select
        p.product_id,
        p.supplier_name,
        p.supplier_id,
        p.supplier_id_available,
        p.supplier_assigned_at,
        p.supplier_assigned_at_available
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
    pr.supplier_assigned_at_available,
    pr.supplier_assigned_at,
    o.created_at as order_created_at,
    'a store order carries a SKU an active DSD vendor delivers direct' as failure
from lines l
left join orders o
    on o.order_id = l.order_id
join products pr
    on pr.product_id = l.product_id
join suppliers s
    on (pr.supplier_id is not null and s.supplier_id = pr.supplier_id)
    or (pr.supplier_id is null and s.supplier_name = pr.supplier_name)
where s.fulfillment_model = 'dsd'
  and s.is_active
  and (
        pr.supplier_assigned_at_available = false
     or pr.supplier_assigned_at is null
     or o.created_at is null
     or o.created_at >= pr.supplier_assigned_at
  )
