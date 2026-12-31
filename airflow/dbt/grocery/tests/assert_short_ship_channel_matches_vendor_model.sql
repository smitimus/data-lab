-- SEMA-16 (dbt mirror): a DSD short-ship must be flagged as detected at a DSD
-- delivery (a warehouse short-ship at the receiving dock).
--
-- WHY THIS EXISTS. `inv.short_ship_events.detected_source` and the vendor's
-- `inv.suppliers.fulfillment_model` are two statements about the same
-- replenishment channel, and until verisim t_d59b551f nothing required them to
-- agree: a DSD vendor's catalogue could also be ordered from our warehouse, so
-- the same SKU had two channels and a pick shortfall at our dock was recorded
-- `detected_source = 'receiving'` against a vendor whose row says
-- direct-store-delivery only. SEMA-30 prevents that upstream (a store order may
-- not carry an active-DSD vendor's SKU); SEMA-16 asks the downstream question —
-- did the EVENT get recorded at the channel its vendor actually delivers
-- through?
--
-- The generator harness already asserts SEMA-16 against the source. This is the
-- dbt-side mirror, and it is worth having because the failure is a SHAPE, not a
-- count: the short-ship book still reconciles perfectly (quantities, memos, fill
-- rate) while the channel split silently regresses, and no other test looks at
-- which vendor a short-ship blames for which channel.
--
-- SCOPED TO THE ORIGINATING STORE ORDER'S WRITE CLOCK (verisim t_d51fc2ca,
-- mirrored here by t_1841b946). `inv.short_ship_events.supplier_id` records the
-- product's CURRENT vendor at the moment the row is written
-- (`record_short_ships` reads `inv.products.supplier_id`), so a vendor change
-- between a store order being raised and its goods being received re-labels the
-- receipt against the NEW vendor. When the verisim 1.3.22 coverage repair
-- (t_b5339905) moved Deli from the INACTIVE DSD vendor FRFP — whose shelves fall
-- back to warehouse ordering BY DESIGN, because `ordering.check_and_create_orders`
-- skips only an ACTIVE DSD vendor — to the ACTIVE DSD vendor KEHE, 158 Deli
-- warehouse store orders had already been raised (2026-12-30 00:00:44 .. 00:59:09
-- on test/107 / 00:00:22 .. 00:59:41 on prod/109), before that boot's assignment
-- at 07:15:52 / 07:20:21. Goods from them arrived at the receiving dock at
-- 20:35:34 .. 23:56:44 and those short-ships took the current vendor (KEHE, dsd)
-- while `detected_source` stayed `'receiving'`: 411 rows on test/107 and 246 on
-- prod/109, all Deli SKUs. Those orders were lawful warehouse-channel orders
-- when raised and the vendor that supplied them at the time is recorded nowhere,
-- exactly the history SEMA-30 scopes out (t_6dde0c4a).
--
-- An epoch clause on the short-ship's own `created_at` does NOT exclude them:
-- that clock is the receiving dock's write instant (20:35), already AFTER the
-- 07:15 assignment. So the scope reaches the ORIGINATING store order through
-- `se.fulfillment_id -> stg_fulfillment_orders.store_order_id ->
-- stg_ordering_store_orders.created_at` and compares that write clock to
-- `stg_inv_products.supplier_assigned_at`. A `dsd_delivery` short has no
-- fulfillment parent (the source CHECK `short_ship_requires_its_parents` ties
-- that to `detected_source`), so its own write clock is the only one there is;
-- `coalesce(so.created_at, se.created_at)` selects the parent clock where it
-- exists. A live wrong-channel short — a receive of a post-assignment order, or
-- a `dsd_delivery` against a warehouse vendor — is written after that assignment
-- and is still flagged, and a fresh seed has no history to scope out.
-- Measured on the source 2026-12-31 (verisim t_d51fc2ca): test/107 411 unscoped
-- -> 0 scoped, prod/109 246 -> 0; a fresh 10-day backfill 88/88 zero-row.
--
-- `supplier_assigned_at` is when THIS product's current vendor became its vendor
-- — the same seam SEMA-14 and SEMA-30 scope to: it moves only when the seed
-- re-points `supplier_id`, never on a lead-time restatement. The clock compared
-- against it is `created_at`, the row's WRITE instant, NOT `order_dt`, the
-- simulated business time: a backfilled order row is written NOW for a historical
-- `order_dt`.
--
-- COMPLETED DAYS ONLY. `event_dt::date < current_date` is the source's own
-- rule: today's short-ships are still being written, a short whose dock receipt
-- lands this evening against this morning's order is not a defect yet. The
-- predicate is the source's literal `event_dt::date < CURRENT_DATE`, so a
-- wrong-channel row written today reads as green until tomorrow.
--
-- WHAT CHANGES WHEN THE EPOCH COLUMN IS UNAVAILABLE (pre-1.3.23 ingest).
-- `stg_inv_products` probes `raw_inv.products` for `supplier_assigned_at` and
-- publishes a typed NULL plus `supplier_assigned_at_available = false` when the
-- column is absent (the same degradation shape as `supplier_id_available`;
-- verisim 1.3.23 / t_6dde0c4a). This test MUST NOT silently drop the predicate
-- on such a slot: `NULL >= NULL` is NULL, so the naive comparison would return 0
-- rows and read as green. The epoch clause is therefore DISJUNCTIVE and falls
-- back to the unscoped check — every wrong-channel short is flagged, precisely
-- the state that caught the Deli history unscoped. The same fail-closed rule
-- keeps a row in scope when the column is present but the epoch is NULL, or when
-- both clocks are NULL (a missing parent store order and a missing short-ship
-- write clock): an absent clock cannot exonerate a row.
--
-- SEVERITY. `dbt_project.yml` sets `tests: +severity: error` and this test
-- inherits it. Do NOT demote it to warn or disable it: a wrong-channel short is
-- a real defect, and the epoch scope exists to keep the test meaningful on real
-- history, not to make it quieter.
--
-- VACUOUS on a slot whose source predates the vendor layer (t_57b1a1ab):
-- `stg_inv_short_ship_events` degrades to a typed empty set, so this returns
-- nothing. Stated rather than guarded — there is no short-ship book to
-- contradict on such a slot.
--
-- A fixture harness pins the channel arms, the epoch class (through the
-- originating store order), the own-clock-only leak, the degraded-epoch
-- fallback, the fail-closed NULL clocks and the completed-day rule in CI:
-- `ci/tests/test_sema16_epoch_gate.py`.
--
-- MEASURED on the slots' staging views at grocery 1.3.25 (2026-12-31): the
-- channel predicate reads 411 offenders on test/107 and 246 on prod/109
-- unscoped, all of them with a post-assignment dock clock — so an
-- own-clock-only scope would flag all 411 / 246 — and 0 under the parent
-- store-order clock on both. `dbt test --select
-- assert_short_ship_channel_matches_vendor_model` → PASS (0 rows) on 107.

with short_ships as (
    select
        se.short_ship_id,
        se.supplier_id,
        se.product_id,
        se.detected_source,
        se.fulfillment_id,
        se.created_at,
        se.event_dt
    from {{ ref('stg_inv_short_ship_events') }} se
),

suppliers as (
    select
        s.supplier_id,
        s.fulfillment_model
    from {{ ref('stg_inv_suppliers') }} s
),

products as (
    select
        p.product_id,
        p.supplier_assigned_at,
        p.supplier_assigned_at_available
    from {{ ref('stg_inv_products') }} p
),

fulfillment_orders as (
    select
        fo.fulfillment_id,
        fo.store_order_id
    from {{ ref('stg_fulfillment_orders') }} fo
),

store_orders as (
    select
        so.order_id,
        so.created_at
    from {{ ref('stg_ordering_store_orders') }} so
)

select
    se.short_ship_id,
    se.supplier_id,
    se.product_id,
    se.detected_source,
    s.fulfillment_model,
    se.event_dt,
    se.fulfillment_id,
    fo.store_order_id,
    se.created_at as short_ship_created_at,
    so.created_at as store_order_created_at,
    ip.supplier_assigned_at,
    ip.supplier_assigned_at_available,
    'a short-ship was detected at a channel its vendor does not deliver through' as failure
from short_ships se
join suppliers s
    on s.supplier_id = se.supplier_id
join products ip
    on ip.product_id = se.product_id
left join fulfillment_orders fo
    on fo.fulfillment_id = se.fulfillment_id
left join store_orders so
    on so.order_id = fo.store_order_id
where (
        (s.fulfillment_model = 'dsd' and se.detected_source = 'receiving')
        or (s.fulfillment_model = 'warehouse' and se.detected_source = 'dsd_delivery')
    )
  and se.event_dt::date < current_date
  and (
        ip.supplier_assigned_at_available = false
        or ip.supplier_assigned_at is null
        or coalesce(so.created_at, se.created_at) is null
        or coalesce(so.created_at, se.created_at) >= ip.supplier_assigned_at
    )
