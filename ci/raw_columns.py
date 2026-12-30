# GENERATED from the live EDW by ci/dump_raw_columns.py on 2026-11-29, plus the
# one column verisim 1.3.23 added (t_6dde0c4a: raw_inv.products.supplier_assigned_at,
# measured on test/107 at 2026-12-30 and re-dumped for that key only).
# 41 tables, 571 columns, every one of type `text` (that is what the
# landzone really holds: grocery_ingest_api._ensure_table builds each table
# from the Verisim API JSON payload, so every value arrives as text and each
# staging model does its own casting).
#
# A HAND-DUMPED SNAPSHOT OF A LAYER WHOSE SHAPE IS DECIDED AT RUN TIME. The
# raw tables are created from whatever the running Verisim image serves, so
# no process in this repo can keep this file current -- it has to be
# re-dumped when the source changes. The counts below are computed from
# the dump rather than typed by hand, and ci/check_raw_columns_fresh.py
# compares them against the live EDW.
#
# Keyed by `schema.table`, NOT by bare table name: `products`, `orders`,
# `items` and `loads` each exist in two schemas with DIFFERENT columns
# (raw_pos.products has price/cost, raw_inv.products has reorder_point), so
# a bare-name key would silently merge them and lose columns.
#
# This is the authoritative raw contract for CI. `models/sources.yml`
# documents only the columns that carry TESTS, which is ~40% of what the
# staging models actually read -- building a fixture from sources.yml alone
# fails with `column "_sdc_extracted_at" does not exist` in 23 of the 34
# staging models (measured 2026-10-01, the first CI dbt build).
RAW_COLUMNS: dict[str, list[str]] = {
    "raw_fulfillment.items": ["item_id", "fulfillment_id", "product_id", "quantity_requested", "quantity_picked", "pick_status", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_fulfillment.orders": ["fulfillment_id", "store_order_id", "warehouse_location_id", "assigned_to", "status", "started_at", "completed_at", "created_at", "warehouse_name", "assigned_to_name", "lines_picked", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_hr.employees": ["employee_id", "location_id", "first_name", "last_name", "email", "hire_date", "termination_date", "department", "job_title", "hourly_rate", "status", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_hr.locations": ["location_id", "name", "address", "city", "state", "zip", "phone", "opened_date", "location_type", "store_sqft", "num_aisles", "is_active", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_hr.schedules": ["schedule_id", "location_id", "employee_id", "scheduled_date", "department", "shift_start", "shift_end", "status", "created_at", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_inv.dsd_deliveries": ["dsd_delivery_id", "schedule_id", "supplier_id", "supplier_name", "location_id", "location_name", "delivery_date", "delivered_at", "scheduled_window", "total_units", "total_value", "line_count", "created_at", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_inv.dsd_delivery_items": ["dsd_item_id", "dsd_delivery_id", "supplier_id", "supplier_name", "location_id", "location_name", "delivery_date", "product_id", "product_name", "category", "quantity_delivered", "unit_cost", "line_total", "created_at", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_inv.products": ["inv_product_id", "product_id", "product_name", "category", "sku", "reorder_point", "reorder_qty", "unit_of_measure", "supplier_id", "supplier_name", "lead_time_days", "supplier_assigned_at", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_inv.receipt_items": ["receipt_item_id", "receipt_id", "product_id", "product_name", "category", "quantity", "unit_cost", "line_total", "received_dt", "supplier_name", "location_id", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_inv.receipts": ["receipt_id", "load_id", "location_id", "received_dt", "supplier_name", "po_number", "total_cost", "line_items", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_inv.short_ship_events": ["short_ship_id", "fulfillment_item_id", "fulfillment_id", "supplier_id", "supplier_name", "product_id", "product_name", "category", "location_id", "location_name", "detected_source", "quantity_requested", "quantity_picked", "quantity_short", "unit_cost", "short_value", "promised_lead_time_days", "realized_lead_time_days", "is_creditable", "event_dt", "scenario_tag", "created_at", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_inv.shrinkage_events": ["shrinkage_id", "product_id", "location_id", "quantity", "reason", "estimated_cost", "recorded_at", "recorded_by", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_inv.sku_demand_daily": ["location_id", "location_name", "product_id", "product_name", "category", "demand_date", "requested_units", "fulfilled_units", "lost_units", "lost_value", "line_count", "last_updated", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_inv.stock_levels": ["stock_id", "product_id", "location_id", "product_name", "category", "quantity_on_hand", "quantity_reserved", "reorder_point", "reorder_qty", "last_updated", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_inv.stockout_events": ["stockout_id", "channel", "pos_transaction_id", "online_order_id", "pos_transaction_item_id", "online_order_item_id", "product_id", "product_name", "category", "location_id", "location_name", "requested_quantity", "fulfilled_quantity", "lost_quantity", "unit_price", "lost_value", "event_dt", "scenario_tag", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_inv.supplier_credit_memos": ["credit_memo_id", "credit_memo_number", "short_ship_id", "supplier_id", "supplier_name", "product_id", "product_name", "category", "location_id", "location_name", "credit_quantity", "unit_cost", "credit_amount", "short_reason", "memo_status", "claim_deadline", "submitted_dt", "resolved_dt", "resolved_by", "rejection_reason", "scenario_tag", "created_at", "updated_at", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_inv.supplier_delivery_schedules": ["schedule_id", "supplier_id", "supplier_name", "supplier_code", "location_id", "location_name", "delivery_weekday", "window_start", "window_end", "is_active", "created_at", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_inv.suppliers": ["supplier_id", "supplier_name", "supplier_code", "fulfillment_model", "lead_time_mean_days", "lead_time_stddev_days", "short_ship_rate", "credit_eligible", "credit_window_days", "credit_settle_mean_days", "credit_settle_stddev_days", "is_active", "product_count", "short_ship_count", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_online.order_events": ["event_id", "order_id", "event_type", "event_dt", "note", "created_at", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_online.order_items": ["item_id", "order_id", "product_id", "product_name", "quantity", "unit_price", "line_total", "placed_dt", "created_at", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_online.orders": ["order_id", "order_number", "location_id", "member_id", "placed_dt", "fulfillment_type", "status", "subtotal", "service_fee", "tax", "total", "payment_method", "pickup_window_start", "pickup_window_end", "promised_delivery_dt", "completed_dt", "scenario_tag", "created_at", "updated_at", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_ordering.store_order_items": ["item_id", "order_id", "product_id", "quantity_requested", "quantity_approved", "notes", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_ordering.store_orders": ["order_id", "store_location_id", "warehouse_location_id", "created_by", "order_dt", "requested_delivery_dt", "approved_by", "approved_dt", "status", "notes", "created_at", "updated_at", "store_name", "warehouse_name", "line_items", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_pos.combo_deals": ["deal_id", "name", "description", "deal_type", "trigger_qty", "trigger_department", "deal_price", "valid_from", "valid_until", "is_active", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_pos.coupons": ["coupon_id", "code", "description", "coupon_type", "discount_value", "min_purchase", "department", "uses_count", "max_uses", "valid_from", "valid_until", "is_active", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_pos.customers": ["customer_id", "age_band", "household_size", "segment", "loyalty_member_count", "first_signup_date", "created_at", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_pos.departments": ["department_id", "name", "code", "is_active", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_pos.loyalty_members": ["member_id", "first_name", "last_name", "email", "signup_date", "points_balance", "tier", "customer_id", "created_at", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_pos.loyalty_point_transactions": ["pt_id", "member_id", "transaction_id", "points_earned", "points_redeemed", "reason", "balance_after", "created_at", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_pos.price_history": ["price_history_id", "product_id", "product_name", "category", "old_price", "new_price", "changed_at", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_pos.products": ["product_id", "sku", "upc", "name", "brand", "department", "category", "subcategory", "unit_size", "unit_of_measure", "cost", "current_price", "reference_price", "price_elasticity", "is_organic", "is_local", "is_active", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_pos.return_items": ["return_item_id", "return_id", "transaction_item_id", "product_id", "product_name", "quantity", "refund_amount", "return_dt", "transaction_id", "created_at", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_pos.returns": ["return_id", "transaction_id", "location_id", "member_id", "return_dt", "reason", "refund_method", "refund_amount", "is_restocked", "scenario_tag", "created_at", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_pos.transaction_items": ["item_id", "transaction_id", "product_id", "product_name", "category", "quantity", "unit_price", "discount", "line_total", "transaction_dt", "location_id", "created_at", "coupon_id", "deal_id", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_pos.transactions": ["transaction_id", "location_id", "employee_id", "member_id", "transaction_dt", "subtotal", "coupon_savings", "deal_savings", "tax", "total", "payment_method", "scenario_tag", "created_at", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_pricing.ad_items": ["ad_item_id", "ad_id", "product_id", "promoted_price", "discount_pct", "created_at", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_pricing.weekly_ads": ["ad_id", "ad_name", "start_date", "end_date", "created_at", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_timeclock.events": ["event_id", "employee_id", "employee_name", "location_id", "location_name", "event_type", "event_dt", "notes", "created_at", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_transport.load_items": ["item_id", "load_id", "fulfillment_id", "store_order_id", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_transport.loads": ["load_id", "truck_id", "driver_id", "warehouse_location_id", "destination_location_id", "status", "departed_at", "arrived_at", "created_at", "license_plate", "driver", "from_warehouse", "to_store", "distance_miles", "route_cost", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
    "raw_transport.trucks": ["truck_id", "license_plate", "make", "model", "year", "capacity_pallets", "is_active", "_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"],
}

SNAPSHOT_TABLE_COUNT = 41
SNAPSHOT_COLUMN_COUNT = 571
SNAPSHOT_DUMPED_ON = "2026-12-30"
