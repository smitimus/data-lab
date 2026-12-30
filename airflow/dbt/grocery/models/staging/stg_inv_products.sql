with inv_products as (
    select * from {{ source('raw_inv', 'products') }}
),

pos_products as (
    select
        product_id,
        name        as product_name,
        category,
        sku
    from {{ source('raw_pos', 'products') }}
),

-- The vendor reference became first-class in verisim t_57b1a1ab:
-- `inv.products.supplier_id` is a real FK to `inv.suppliers`, and
-- `supplier_name` is kept as a denormalised display copy written from the vendor
-- row in the SAME statement — so the two can never disagree (harness SEMA-27).
--
-- WHY THE COLUMNS ARE PROBED RATHER THAN SELECTED. The API is data-lab's only
-- ingest path, and `/grocery/inventory/products` projects its own column list —
-- the raw table is built by `_ensure_table` from the API payload keys. When the
-- route does not serve a key, the raw relation has no such COLUMN at all, and a
-- plain `ip.<col>` in the SELECT below fails at PARSE time with
-- `column "<col>" does not exist` while compiling — before any coalesce could
-- see a NULL. That takes `dbt run --select staging` down, which is one
-- invocation covering the whole layer.
--
-- `supplier_id` was the first such column: measured 2026-10-04 on dev 106 and
-- test 107 the route served neither it nor the assignment clock, so both were
-- absent from `raw_inv.products`.
--
-- `supplier_assigned_at` (added to the payload in verisim 1.3.23 / t_6dde0c4a,
-- the same seam SEMA-14 and SEMA-30 scope to) is the second. It is projected
-- behind a `_has_column` guard in the shared inventory/products route, so:
--   * on verisim 1.3.23+ the payload carries 12 keys (`supplier_assigned_at`
--     included), `_ensure_table` / `_detect_schema_drift` land the column, and
--     the probe below takes the REAL branch;
--   * on an older image — or a raw table loaded BEFORE the re-ingest on a slot
--     that has the new pin — the COLUMN is absent and the probe takes the
--     degraded branch: a typed `null::timestamptz` plus
--     `supplier_assigned_at_available = false`. Nothing may read that NULL as
--     "this product has no assignment": it means THIS SLOT CANNOT ANSWER.
--
-- So this uses the same compile-time probe the stockout and elasticity models use:
-- ask the database which columns the raw relation actually has. `nullif(...)` on
-- the display copy keeps the old behaviour exactly (join on supplier_name when
-- there is no id to join on) while giving a new consumer the real key as soon as
-- the source serves it.
--
-- A NULL supplier_id is a legitimate state, not a gap: a product not sourced from
-- a known vendor. Do NOT add a not_null test, and do not read it as an orphan.
-- A NULL `supplier_assigned_at` on a row where `supplier_assigned_at_available`
-- is true is likewise not asserted here; SEMA-30's dbt mirror keeps such a row
-- in scope rather than treating a missing epoch as an exemption.
{% set has_supplier_id = 'supplier_id' in _relation_column_names('raw_inv', 'products') %}
{% set has_supplier_assigned_at = 'supplier_assigned_at' in _relation_column_names('raw_inv', 'products') %}

joined as (
    select
        ip.inv_product_id,
        ip.product_id,
        p.product_name,
        p.category,
        p.sku,
        ip.reorder_point,
        ip.reorder_qty,
        ip.unit_of_measure,
        -- The denormalised display copy, unchanged from before this card: kept
        -- working for every existing reader, and it cannot disagree with
        -- supplier_id because the source writes both in the same statement.
        ip.supplier_name,
        {% if has_supplier_id %}
        -- New: the real FK. Null on a slot whose source predates t_57b1a1ab, and
        -- null legitimately for a product with no known vendor.
        ip.supplier_id                             as supplier_id,
        {% else %}
        -- Source predates the card: the column does not exist on the raw relation,
        -- so the probe said so and we emit a typed NULL rather than a name the
        -- mart would have to parse. `supplier_id_available` below tells a
        -- consumer which of the two branches produced this row.
        null::text                                 as supplier_id,
        {% endif %}
        -- Whether THIS row's supplier_id came from the source or from the
        -- degradation branch. Not business data; nothing should filter on it.
        {{ 'true' if has_supplier_id else 'false' }} as supplier_id_available,
        {% if has_supplier_assigned_at %}
        -- The instant the product's CURRENT vendor became its vendor
        -- (verisim t_6dde0c4a). The raw landzone is all TEXT, so the cast is
        -- what publishes the timestamp type; the degraded arm below declares the
        -- same type so the two branches cannot disagree.
        ip.supplier_assigned_at::timestamptz       as supplier_assigned_at,
        {% else %}
        -- Source predates verisim 1.3.23 (or its ingest never saw the new payload
        -- key): the raw relation has no such column, so emit a typed NULL rather
        -- than a name that fails to parse. `supplier_assigned_at_available` tells
        -- a consumer this NULL means "the slot cannot answer", not "no
        -- assignment".
        null::timestamptz                          as supplier_assigned_at,
        {% endif %}
        -- Whether THIS row's supplier_assigned_at came from the source or from the
        -- degradation branch. Not business data; nothing should filter on it —
        -- except a test that must degrade its own predicate when the epoch is
        -- unavailable.
        {{ 'true' if has_supplier_assigned_at else 'false' }} as supplier_assigned_at_available,
        ip.lead_time_days
    from inv_products ip
    left join pos_products p on p.product_id = ip.product_id
)

select * from joined
