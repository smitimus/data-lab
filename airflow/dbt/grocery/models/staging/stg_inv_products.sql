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
-- WHY THE COLUMN IS PROBED RATHER THAN SELECTED. The API is data-lab's only
-- ingest path, and `/grocery/inventory/products` does NOT serve `supplier_id` — it
-- selects inv_product_id, product_id, the pos.products name/category/sku,
-- reorder_point, reorder_qty, unit_of_measure, supplier_name and lead_time_days.
-- The raw table is built by `_ensure_table` from the API payload keys, so on BOTH
-- current slots (dev 106, test 107, measured 2026-10-04) `raw_inv.products` has no
-- supplier_id COLUMN at all, and a plain `ip.supplier_id` in the SELECT below
-- would fail at PARSE time with `column "supplier_id" does not exist` while
-- compiling — before any coalesce could see a NULL. That takes `dbt run --select
-- staging` down, which is one invocation covering the whole layer.
--
-- So this uses the same compile-time probe the stockout and elasticity models use:
-- ask the database which columns the raw relation actually has. `nullif(...)` on
-- the display copy keeps the old behaviour exactly (join on supplier_name when
-- there is no id to join on) while giving a new consumer the real key as soon as
-- the source serves it.
--
-- A NULL supplier_id is a legitimate state, not a gap: a product not sourced from
-- a known vendor. Do NOT add a not_null test, and do not read it as an orphan.
{% set has_supplier_id = 'supplier_id' in _relation_column_names('raw_inv', 'products') %}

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
        -- mart would have to parse. `source_relation_available` below tells a
        -- consumer which of the two branches produced this row.
        null::text                                 as supplier_id,
        {% endif %}
        -- Whether THIS row's supplier_id came from the source or from the
        -- degradation branch. Not business data; nothing should filter on it.
        {{ 'true' if has_supplier_id else 'false' }} as supplier_id_available,
        ip.lead_time_days
    from inv_products ip
    left join pos_products p on p.product_id = ip.product_id
)

select * from joined
