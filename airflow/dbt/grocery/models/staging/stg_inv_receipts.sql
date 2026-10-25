with source as (
    select * from {{ source('raw_inv', 'receipts') }}
),

-- NO HEADER VENDOR, and the probe that looked for one is RETIRED (t_8fd2e8ae,
-- following verisim t_7d966a37). Measured on a fresh 30-day backfill against
-- verisim image sha256:3436724c (grocery API at origin/main 477eb47), and
-- re-measured on four independent 8-day seeds:
--
--     inv.receipts             78 rows
--       with supplier_id        0      -- the payload has no such key at all
--       with supplier_name      0      -- the key is served, NULL on every row
--       with load_id           78      -- every receipt is one of our own warehouse loads
--     inv.receipt_items     18,539 lines, 18,539 (100%) resolving to a vendor
--       vendors per receipt:  1 -> 3,  2 -> 11,  3 -> 1,  5 -> 63   (75 of 78 span 2-5)
--
-- Re-measured independently on test 107 (same image, own ingest) at adoption:
-- the same 78 receipts, 0 with supplier_name, 78 with load_id, and 17,943 of
-- 17,943 receipt lines (100%) resolving to a vendor, 75 of 78 receipts spanning
-- 2-4 vendors. The line COUNT moves with how much of the feed has landed; the
-- coverage ratio and the "75 of 78 span several vendors" shape do not.
--
-- WHY IT CAN NEVER BE POPULATED. The only grocery writer of inv.receipts is
-- transport.receive_delivered_loads, and its INSERT is
-- (receipt_id, location_id, received_dt, po_number, load_id, total_cost) — it writes
-- neither supplier_id nor supplier_name. A DSD drop deliberately writes NO receipt at
-- all (suppliers.generate_dsd_deliveries): a receipt there would double-count goods
-- already received on our own truck, and its vendor is carried on
-- inv.dsd_deliveries.supplier_id (NOT NULL, populated on every row).
--
-- WHY A HEADER VENDOR WOULD BE WRONG RATHER THAN MERELY MISSING. A receipt is one of
-- our own loads, so its goods belong to the PRODUCTS' vendors. 75 of 78 receipts span
-- 2-5 vendors (63 span all five); the 3 that span one do so by coincidence. A single
-- header vendor would be a wrong answer on 96% of receipts, not a NULL.
--
-- WHERE VENDOR ATTRIBUTION ACTUALLY LIVES: on the line. Every receipt line reaches a
-- vendor through stg_inv_receipt_items.product_id -> stg_inv_products.supplier_id
-- (18,539 of 18,539 lines). "Which vendors' goods arrived on this receipt" is a
-- per-line rollup; "which vendor supplied this product" is also carried on
-- stg_inv_stock_levels.supplier_name. Never a column of this header.
--
-- WHAT THIS MODEL DOES ABOUT IT. supplier_id stays in the projection as a typed NULL
-- so the model keeps its shape for existing readers and so the measured fact ("no
-- header vendor exists") is visible in the contract instead of silently absent. Do NOT
-- add a not_null test and do NOT read it as an orphan.
--
-- The compile-time probe is gone: `/grocery/inventory/receipts` will never project the
-- key (verisim pinned that with grocery/api/tests/
-- test_inventory_receipts_no_header_vendor.py, five tests), raw_inv.receipts stays at
-- its 8 columns, and a probe whose answer can only ever be false is a lie about the
-- source. supplier_id_available is retired with it: with one branch left it could only
-- publish false, which reads as "the column may be available on another slot" — the
-- exact misreading this retirement exists to end.
--
-- supplier_name is the denormalised display copy the route DOES serve. It is NULL on
-- every grocery row, so grouping receipts by it puts the whole estate in one NULL
-- bucket. Use the per-line join above.
--
-- `line_items` is likewise not a column of inv.receipts: it is a COUNT the route
-- computes from the receipt's own lines. It is kept because it was always here,
-- but it is a count of LOADED lines, so 0 on a receipt whose lines have not been
-- ingested is a fact about the load rather than about the receipt.

renamed as (
    select
        receipt_id,
        location_id,
        received_dt::timestamptz                as received_dt,
        received_dt::date                       as received_date,
        -- The denormalised display copy. Always NULL for grocery; see above.
        supplier_name,
        -- No header vendor exists and none is coming. Typed NULL, not a gap.
        null::text                              as supplier_id,
        po_number,
        total_cost::numeric                     as total_cost,
        line_items::int                         as line_items,
        _sdc_extracted_at                       as _extracted_at
    from source
)

select * from renamed
