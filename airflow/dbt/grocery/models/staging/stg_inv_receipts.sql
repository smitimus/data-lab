with source as (
    select * from {{ source('raw_inv', 'receipts') }}
),

-- The vendor reference became first-class in verisim t_57b1a1ab:
-- `inv.receipts.supplier_id` is a real FK to `inv.suppliers`, written in the same
-- INSERT as the `supplier_name` display copy that is kept for every existing
-- reader (harness SEMA-27 asserts the two can never disagree).
--
-- WHY THE COLUMN IS PROBED. The API is data-lab's only ingest path, and
-- `/grocery/inventory/receipts` does NOT serve `supplier_id` — it selects
-- receipt_id, load_id, location_id, received_dt, supplier_name, po_number,
-- total_cost and a computed `COUNT(ri.receipt_item_id) AS line_items` from a LEFT
-- JOIN on inv.receipt_items. The raw table is built by `_ensure_table` from the
-- payload keys, so on dev 106 and test 107 (both measured 2026-10-04, both on
-- images predating the card) `raw_inv.receipts` has no supplier_id column, and a
-- plain `supplier_id` in the SELECT below would raise `column "supplier_id" does
-- not exist` at PARSE time — taking the whole staging invocation down, since
-- `dbt run --select staging` is one invocation. Same compile-time probe as
-- stg_inv_products / stg_inv_stockout_events.
--
-- A NULL supplier_id is a legitimate state and NOT a gap: a receipt that did not
-- come from a known vendor — for a warehouse load carrying our own stock that is
-- the normal case. Do NOT add a not_null test, and do not read it as an orphan.
--
-- `line_items` is likewise not a column of inv.receipts: it is a COUNT the route
-- computes from the receipt's own lines. It is kept because it was always here,
-- but it is a count of LOADED lines, so 0 on a receipt whose lines have not been
-- ingested is a fact about the load rather than about the receipt.
{% set has_supplier_id = 'supplier_id' in _relation_column_names('raw_inv', 'receipts') %}

renamed as (
    select
        receipt_id,
        location_id,
        received_dt::timestamptz                as received_dt,
        received_dt::date                       as received_date,
        -- The denormalised display copy, unchanged from before this card.
        supplier_name,
        {% if has_supplier_id %}
        -- New: the real FK. Null on a slot whose source predates t_57b1a1ab, and
        -- null legitimately for a receipt with no known vendor.
        supplier_id,
        {% else %}
        -- Source predates the card: the raw relation has no such column, so the
        -- probe said so and we emit a typed NULL rather than a name the mart would
        -- have to parse. supplier_id_available below says which branch ran.
        null::text                              as supplier_id,
        {% endif %}
        -- Whether THIS row's supplier_id came from the source or from the
        -- degradation branch. Not business data; nothing should filter on it.
        {{ 'true' if has_supplier_id else 'false' }} as supplier_id_available,
        po_number,
        total_cost::numeric                     as total_cost,
        line_items::int                         as line_items,
        _sdc_extracted_at                       as _extracted_at
    from source
)

select * from renamed
